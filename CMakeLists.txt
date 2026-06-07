cmake_minimum_required(VERSION 3.15)
project(cpp-transcoder VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(AWSSDK REQUIRED COMPONENTS s3)
find_package(CppKafka REQUIRED)
find_package(nlohmann_json CONFIG REQUIRED)
find_package(spdlog CONFIG REQUIRED)

add_executable(transcoder 
    src/main.cpp
    src/core/application.cpp
    src/messaging/kafka_consumer.cpp
    src/messaging/kafka_producer.cpp
    src/storage/s3_transfer.cpp
    src/transcoder/transcoder.cpp
    src/utils/logger.cpp
)

target_include_directories(transcoder PRIVATE src)

target_link_libraries(transcoder
    PRIVATE
        ${AWSSDK_LINK_LIBRARIES}
        RdKafka::rdkafka CppKafka::cppkafka
        nlohmann_json::nlohmann_json
        spdlog::spdlog
        stdc++fs
)
