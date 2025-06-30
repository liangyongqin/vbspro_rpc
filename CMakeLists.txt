# Copyright (c) 2025 Li Auto Inc. and its affiliates
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# ##############################################################################
# Project
# ##############################################################################
set(VBSRPC "erpc")
project(${VBSRPC} LANGUAGES C CXX)

option(CONAN_BUILD "BUILD Framework with local CONAN" OFF)
message(STATUS "Configuring ${VBSRPC}")

# ##############################################################################
# System configuration
# ##############################################################################
set(SYSTEM_NAME "${CMAKE_SYSTEM_NAME}")
set(SYSTEM_VERSION "${CMAKE_SYSTEM_VERSION}")
set(SYSTEM_PROCESSOR "${CMAKE_SYSTEM_PROCESSOR}")

# ##############################################################################
# Set C++17 as the C++ standard required to build the project
# ##############################################################################
if (ARCH STREQUAL "android-arm64")
    add_compile_definitions(ANDROID=1)
    include_directories(${ANDROID_NDK}/toolchains/llvm/prebuilt/linux-x86_64/sysroot/usr/include)
endif()

# ##############################################################################
# Source files
# ##############################################################################
# Set source files
set(PREFIX "${CMAKE_CURRENT_SOURCE_DIR}/src")

set(${VBSRPC}_client_files
    client/ProxyMB.cpp
    client/RpcClient.cpp
)

set(${VBSRPC}_server_files
    server/RpcServer.cpp
    server/RpcServerBase.cpp
    server/RpcServerFactory.cpp
    server/RpcServerImpl.cpp
    server/ServerMB.cpp
    server/RpcServerTransportManager.cpp
)

set(${VBSRPC}_discovery_files
    discovery/RpcDiscoveryMessages.cpp
    discovery/RpcDiscoveryManager.cpp
    discovery/RpcDiscoveryProxy.cpp
    discovery/RpcDiscoveryStub.cpp
)

set(${VBSRPC}_common_files
    xmlparser/RpcXmlParser.cpp
    utils/RpcDataType.cpp
    utils/RpcLog.cpp
    utils/RpcScheduler.cpp
    utils/Utilities.cpp
    strategies/ThreadPoolStrategy.cpp
)

set(${VBSRPC}_transport_files
    transports/ProxyTransport.cpp
    transports/TCPProxyTransport.cpp
    transports/UTCPProxyTransport.cpp
    transports/TCPServerTransport.cpp
    transports/UTCPServerTransport.cpp
    transports/LocalServerTransport.cpp
)

if (NOT WIN32)
    set(${VBSRPC}_uds_transport_files
        transports/UDSProxyTransport.cpp
        transports/UDSServerTransport.cpp
        transports/UDSDiscoveryTransport.cpp
    )
else()
    set(${VBSRPC}_uds_transport_files "")
endif()

set(${VBSRPC}_transport_rtps_files
    transports/RTPSProxyTransport.cpp
    transports/RTPSServerTransport.cpp
    transports/dds/RpcRtpsTransport.cxx
    transports/dds/RpcRtpsTransportPubSubTypes.cxx
    transports/RTPSDiscoveryTransport.cpp
)

set(${VBSRPC}_basic_files
    ${${VBSRPC}_client_files}
    ${${VBSRPC}_server_files}
    ${${VBSRPC}_common_files}
    ${${VBSRPC}_discovery_files}
    ${${VBSRPC}_transport_files}
    ${${VBSRPC}_uds_transport_files}
    ${${VBSRPC}_transport_rtps_files}
)

set(${VBSRPC}_source_files)
foreach(file IN LISTS ${VBSRPC}_basic_files)
    list(APPEND ${VBSRPC}_source_files "${PREFIX}/${file}")
endforeach()

# ##############################################################################
# Set include directories
# ##############################################################################
set(PROJECT_OUT_DIR "${PROJECT_SOURCE_DIR}/../out")

###############################################################################
# Build library
###############################################################################
# 将所有源文件添加到统一库的源文件列表中
list(APPEND UNIFIED_SOURCES
    ${${VBSRPC}_source_files}
)

# 将包含目录添加到统一库的包含目录列表中
list(APPEND UNIFIED_INCLUDE_DIRS
    ${PROJECT_SOURCE_DIR}/include/${VBSRPC}
    ${PROJECT_SOURCE_DIR}/src
)

# 将变量传递回父作用域
set(UNIFIED_SOURCES ${UNIFIED_SOURCES} CACHE INTERNAL "Unified sources for all libraries")
set(UNIFIED_INCLUDE_DIRS ${UNIFIED_INCLUDE_DIRS} CACHE INTERNAL "Unified include directories for all libraries")
