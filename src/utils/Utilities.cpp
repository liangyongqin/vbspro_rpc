/*
 * Copyright (c) 2025 Li Auto Inc. and its affiliates
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <iostream>
#include <cstring>
#include <sstream>
#include <utils/Utilities.h>

#if defined(_WIN32)
#include <Windows.h>
#include <iphlpapi.h>
#pragma comment(lib, "iphlpapi.lib")
#pragma comment(lib, "ws2_32.lib")
#elif defined(__linux)
#include <unistd.h>
#include <net/if.h>
#include <ifaddrs.h>
#include <netpacket/packet.h>
#endif

void vbs::rpc::sleep(unsigned int milliseconds) {
#if defined(WIN32)
    (void)Sleep(milliseconds);
#elif defined(__linux)
    (void)usleep(milliseconds * 1000U);
#endif
}

uint32_t vbs::rpc::get_crc32(const std::vector<uint8_t>& data) {
    uint32_t crc = 0xFFFFFFFF;
    for (size_t i = 0; i < data.size(); ++i) {
        uint8_t byte = data[i];
        crc ^= byte;
        for (int j = 0; j < 8; ++j) {
            if (crc & 1) {
                crc = (crc >> 1) ^ 0xEDB88320;
            } else {
                crc >>= 1;
            }
        }
    }
    return ~crc;
}

uint32_t vbs::rpc::get_host_id() {
    uint32_t host_id = 0;
#if defined(_WIN32)
    PIP_ADAPTER_INFO pAdapterInfo = nullptr;
    PIP_ADAPTER_INFO pAdapter = nullptr;
    ULONG ulOutBufLen = 0;
    uint8_t mac_address[6] = {0};

    // Get the required buffer size
    if (GetAdaptersInfo(nullptr, &ulOutBufLen) != ERROR_BUFFER_OVERFLOW) {
        return 0;
    }

    pAdapterInfo = (PIP_ADAPTER_INFO)malloc(ulOutBufLen);
    if (pAdapterInfo == nullptr) {
        return 0;
    }

    if (GetAdaptersInfo(pAdapterInfo, &ulOutBufLen) == NO_ERROR) {
        for (pAdapter = pAdapterInfo; pAdapter != nullptr; pAdapter = pAdapter->Next) {
            if (pAdapter->Type == MIB_IF_TYPE_ETHERNET && pAdapter->AddressLength == 6) {
                memcpy(mac_address, pAdapter->Address, 6);
                break;
            }
        }
    }

    free(pAdapterInfo);
    std::vector<uint8_t> data(mac_address, mac_address + 6);
    host_id = get_crc32(data);
#else
    ifaddrs* if_list = nullptr;
    ifaddrs* ifa = nullptr;
    uint8_t mac_address[6] = {0};
    getifaddrs(&if_list);
    for (ifa = if_list; ifa != nullptr; ifa = ifa->ifa_next) {
        if (ifa->ifa_addr->sa_family == AF_PACKET && !(ifa->ifa_flags & IFF_LOOPBACK)) {
            auto sa = (struct sockaddr_ll*)ifa->ifa_addr;
            memcpy(mac_address, sa->sll_addr, 6);
            break;
        }
    }
    std::vector<uint8_t> data(mac_address, mac_address + 6);
    host_id = get_crc32(data);

    freeifaddrs(if_list);
#endif
    return host_id;
}

uint32_t vbs::rpc::get_process_id() {
#if defined(_WIN32)
    return static_cast<uint32_t>(GetCurrentProcessId());
#else
    return static_cast<uint32_t>(getpid());
#endif
}

std::string vbs::rpc::to_hex_string(uint32_t number) {
    std::stringstream stream;
    stream << std::hex << number;
    return stream.str();
}
