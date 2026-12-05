cmake_minimum_required(VERSION 3.13)

project(sidkafka C)

set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)
set(CMAKE_WINDOWS_EXPORT_ALL_SYMBOLS ON)

add_library(sidkafka_core STATIC
    common/platform.c
    common/platform_net.c
    common/platform_sync.c
    common/metrics.c
    broker/BrokerInfo.c
    broker/Protocol.c
    broker/ProtocolEncode.c
    broker/ProtocolDecode.c
    broker/TieredStorage.c
    broker/Partition.c
    broker/PartitionSegment.c
    broker/PartitionRead.c
    broker/KRaft.c
    broker/KRaftConsensus.c
    broker/ZkStore.c
    broker/ZkWatch.c
    broker/ZkWal.c
    broker/ZkRpc.c
    broker/Zookeeper.c
    broker/ZkClientNet.c
    broker/ZkClientOps.c
    broker/Zookeeper_Client.c
    broker/BrokerMetaZk.c
    broker/BrokerMetaKraft.c
    broker/BrokerGroup.c
    broker/BrokerDataRpc.c
    broker/SimpleKafkaBroker.c
    client/SimpleKafkaClient.c
    client/Producer.c
    client/Consumer.c
    client/Streams.c
)

add_library(sidkafka SHARED
    common/platform.c
    common/platform_net.c
    common/platform_sync.c
    common/metrics.c
    broker/BrokerInfo.c
    broker/Protocol.c
    broker/ProtocolEncode.c
    broker/ProtocolDecode.c
    broker/TieredStorage.c
    broker/Partition.c
    broker/PartitionSegment.c
    broker/PartitionRead.c
    broker/KRaft.c
    broker/KRaftConsensus.c
    broker/ZkStore.c
    broker/ZkWatch.c
    broker/ZkWal.c
    broker/ZkRpc.c
    broker/Zookeeper.c
    broker/ZkClientNet.c
    broker/ZkClientOps.c
    broker/Zookeeper_Client.c
    broker/BrokerMetaZk.c
    broker/BrokerMetaKraft.c
    broker/BrokerGroup.c
    broker/BrokerDataRpc.c
    broker/SimpleKafkaBroker.c
    client/SimpleKafkaClient.c
    client/Producer.c
    client/Consumer.c
    client/Streams.c
)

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
