import pytest
import subprocess
import time
import os
import tempfile
import json
import boto3
from testcontainers.core.container import DockerContainer
from testcontainers.kafka import KafkaContainer
from kafka import KafkaProducer

def generate_test_video(path):
    # Use ffmpeg to generate a simple 1-second mp4 file
    subprocess.run([
        "ffmpeg", "-y", "-f", "lavfi", "-i", "testsrc=duration=1:size=640x360:rate=30",
        "-c:v", "libx264", "-pix_fmt", "yuv420p", path
    ], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

@pytest.fixture(scope="session")
def floci_container():
    # Floci seems to act like localstack based on port 4566
    container = DockerContainer("floci/floci:latest")
    container.with_exposed_ports(4566)
    container.with_env("FLOCI_STORAGE_MODE", "memory")
    container.start()
    
    # Wait until it's ready (give it a few seconds)
    time.sleep(3)
    yield container
    container.stop()

@pytest.fixture(scope="session")
def kafka_container():
    # Configure Kafka with SASL_PLAINTEXT
    jaas_config = """
KafkaServer {
    org.apache.kafka.common.security.plain.PlainLoginModule required
    username="dummy_user"
    password="dummy_password"
    user_dummy_user="dummy_password";
};
"""
    jaas_file = tempfile.NamedTemporaryFile(delete=False)
    jaas_file.write(jaas_config.encode('utf-8'))
    jaas_file.close()

    container = KafkaContainer("confluentinc/cp-kafka:7.4.0")
    container.with_env("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", "BROKER:PLAINTEXT,PLAINTEXT:SASL_PLAINTEXT")
    container.with_env("KAFKA_INTER_BROKER_LISTENER_NAME", "BROKER")
    container.with_env("KAFKA_SASL_ENABLED_MECHANISMS", "PLAIN")
    container.with_env("KAFKA_SASL_MECHANISM_INTER_BROKER_PROTOCOL", "PLAIN")
    container.with_env("KAFKA_OPTS", "-Djava.security.auth.login.config=/etc/kafka/kafka_server_jaas.conf")
    container.with_volume_mapping(jaas_file.name, "/etc/kafka/kafka_server_jaas.conf")
    
    container.start()
    yield container
    container.stop()
    os.remove(jaas_file.name)

def test_transcode_workflow(floci_container, kafka_container, bin_path):
    # 1. Setup Environment
    # 1.1 Kafka credentials (dummy)
    secrets_dir = tempfile.mkdtemp()
    with open(os.path.join(secrets_dir, "user"), "w") as f:
        f.write("dummy_user")
    with open(os.path.join(secrets_dir, "password"), "w") as f:
        f.write("dummy_password")
    
    kafka_broker = kafka_container.get_bootstrap_server()
    with open(os.path.join(secrets_dir, "broker_endpoint"), "w") as f:
        f.write(kafka_broker)

    # 1.2 Floci setup
    floci_port = floci_container.get_exposed_port(4566)
    floci_host = floci_container.get_container_host_ip()
    floci_url = f"http://{floci_host}:{floci_port}"

    # Setup boto3 client
    s3_client = boto3.client(
        "s3",
        endpoint_url=floci_url,
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name="us-east-1"
    )

    input_bucket = "input-videos"
    output_bucket = "output-videos"
    
    # Create buckets
    try:
        s3_client.create_bucket(Bucket=input_bucket)
        s3_client.create_bucket(Bucket=output_bucket)
    except Exception as e:
        print(f"Buckets might already exist: {e}")

    # Generate and upload video
    test_video_path = os.path.join(os.getcwd(), "test_video.mp4")
    generate_test_video(test_video_path)
    
    video_id = "test-vid-123"
    s3_client.upload_file(test_video_path, input_bucket, f"{video_id}.mp4")

    # 2. Start transcoder binary
    env = os.environ.copy()
    env["KAFKA_UPLOADED_TOPIC"] = "video.uploaded"
    env["KAFKA_TRANSCODED_TOPIC"] = "video.transcoded"
    env["KAFKA_GROUP_ID"] = "test-group"
    env["OUTPUT_S3_PREFIX"] = f"s3://{output_bucket}/"
    env["AWS_ENDPOINT_URL"] = floci_url
    env["KAFKA_SECRET_PATH"] = secrets_dir
    env["AWS_ACCESS_KEY_ID"] = "test"
    env["AWS_SECRET_ACCESS_KEY"] = "test"
    env["AWS_DEFAULT_REGION"] = "us-east-1"
    
    if not os.path.exists(bin_path):
        pytest.skip(f"Binary not found at {bin_path}, skipping end-to-end execution test.")

    # Pre-create Kafka topics to avoid Unknown topic error in transcoder
    from kafka.admin import KafkaAdminClient, NewTopic
    admin = KafkaAdminClient(
        bootstrap_servers=kafka_broker,
        security_protocol="SASL_PLAINTEXT",
        sasl_mechanism="PLAIN",
        sasl_plain_username="dummy_user",
        sasl_plain_password="dummy_password"
    )
    try:
        admin.create_topics([
            NewTopic(name="video.uploaded", num_partitions=1, replication_factor=1),
            NewTopic(name="video.transcoded", num_partitions=1, replication_factor=1)
        ])
    except Exception as e:
        print(f"Topic creation info: {e}")

    # Start subprocess
    proc = subprocess.Popen([bin_path], env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    try:
        # Give it a second to start consuming
        time.sleep(2)

        # Check if process crashed immediately
        if proc.poll() is not None:
            stdout, stderr = proc.communicate()
            pytest.fail(f"Transcoder crashed early. Stdout: {stdout}, Stderr: {stderr}")

        # 3. Produce Kafka Event
        producer = KafkaProducer(
            bootstrap_servers=kafka_broker,
            security_protocol="SASL_PLAINTEXT",
            sasl_mechanism="PLAIN",
            sasl_plain_username="dummy_user",
            sasl_plain_password="dummy_password",
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        event = {
            "source_s3_uri": f"s3://{input_bucket}/{video_id}.mp4",
            "video_id": video_id
        }
        producer.send("video.uploaded", event)
        producer.flush()

        # 4. Verification: Wait for output file to appear in S3
        timeout = 30
        start_time = time.time()
        file_found = False
        
        while time.time() - start_time < timeout:
            # Check if process crashed
            if proc.poll() is not None:
                stdout, stderr = proc.communicate()
                pytest.fail(f"Transcoder crashed while processing. Stdout: {stdout}, Stderr: {stderr}")

            response = s3_client.list_objects_v2(Bucket=output_bucket)
            if "Contents" in response:
                for obj in response["Contents"]:
                    if video_id in obj['Key']:
                        file_found = True
                        break
            if file_found:
                break
            time.sleep(1)

        if not file_found:
            proc.terminate()
            try:
                stdout, stderr = proc.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                stdout, stderr = proc.communicate()
            pytest.fail(f"Transcoded output file not found in S3. Transcoder logs:\nSTDOUT:\n{stdout.decode()}\nSTDERR:\n{stderr.decode()}")
        
        assert file_found, "Transcoded output file not found in S3"

    finally:
        # Cleanup
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            
        if os.path.exists(test_video_path):
            os.remove(test_video_path)
