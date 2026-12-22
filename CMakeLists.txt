cmake_minimum_required(VERSION 3.13)

project(sidkafka C)

set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)
set(CMAKE_WINDOWS_EXPORT_ALL_SYMBOLS ON)

set(SIDKAFKA_COMMON_SOURCES
    common/platform.c
    common/platform_net.c
    common/platform_sync.c
    common/metrics.c
)

set(SIDKAFKA_BROKER_SOURCES
    broker/core/BrokerInfo.c
    broker/core/BrokerMetaZk.c
    broker/core/BrokerMetaKraft.c
    broker/core/BrokerGroup.c
    broker/core/BrokerDataRpc.c
    broker/core/SimpleKafkaBroker.c
    broker/protocol/Protocol.c
    broker/protocol/ProtocolEncode.c
    broker/protocol/ProtocolDecode.c
    broker/partition/TieredStorage.c
    broker/partition/Partition.c
    broker/partition/PartitionSegment.c
    broker/partition/PartitionRead.c
    broker/kraft/KRaft.c
    broker/kraft/KRaftConsensus.c
    broker/zookeeper/server/ZkStore.c
    broker/zookeeper/server/ZkWatch.c
    broker/zookeeper/server/ZkWal.c
    broker/zookeeper/server/ZkRpc.c
    broker/zookeeper/server/Zookeeper.c
    broker/zookeeper/client/ZkClientNet.c
    broker/zookeeper/client/ZkClientOps.c
    broker/zookeeper/client/Zookeeper_Client.c
)

set(SIDKAFKA_CLIENT_SOURCES
    client/SimpleKafkaClient.c
    client/Producer.c
    client/Consumer.c
    client/Streams.c
)

set(SIDKAFKA_SOURCES
    ${SIDKAFKA_COMMON_SOURCES}
    ${SIDKAFKA_BROKER_SOURCES}
    ${SIDKAFKA_CLIENT_SOURCES}
)

add_library(sidkafka_core STATIC ${SIDKAFKA_SOURCES})
add_library(sidkafka SHARED ${SIDKAFKA_SOURCES})

target_include_directories(sidkafka_core PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_include_directories(sidkafka PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)

if(WIN32)
    target_link_libraries(sidkafka_core PUBLIC ws2_32 mswsock)
    target_compile_definitions(sidkafka_core PUBLIC _CRT_SECURE_NO_WARNINGS)
    target_link_libraries(sidkafka PUBLIC ws2_32 mswsock)
    target_compile_definitions(sidkafka PUBLIC _CRT_SECURE_NO_WARNINGS)
else()
    find_package(Threads REQUIRED)
    target_link_libraries(sidkafka_core PUBLIC Threads::Threads)
    target_link_libraries(sidkafka PUBLIC Threads::Threads)
endif()

if(MSVC)
    target_compile_options(sidkafka_core PRIVATE /W4 /WX-)
else()
    target_compile_options(sidkafka_core PRIVATE -Wall -Wextra -Wpedantic)
endif()

add_executable(kafka src/main.c)
target_link_libraries(kafka PRIVATE sidkafka_core)

add_executable(live_client src/live_client.c)
target_link_libraries(live_client PRIVATE sidkafka_core)

enable_testing()

foreach(test_name test_protocol test_partition test_zookeeper test_cluster test_modern_kafka)
    add_executable(${test_name} test/${test_name}.c)
    target_link_libraries(${test_name} PRIVATE sidkafka_core)
    add_test(NAME ${test_name} COMMAND ${test_name})
endforeach()

add_executable(bench_kafka test/bench_kafka.c)
target_link_libraries(bench_kafka PRIVATE sidkafka_core)
