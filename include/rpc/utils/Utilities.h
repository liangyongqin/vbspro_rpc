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

#ifndef INCLUDE_RPC_UTILS_UTILITIES_H_
#define INCLUDE_RPC_UTILS_UTILITIES_H_

#include <cstdint>
#include <vector>
#include <cstddef>
#include <string>
#include <memory>
#include <iostream>
#include <mutex>
#include <condition_variable>
#include <functional>

#include "../rpc_dll.h"

namespace vbs {
namespace rpc {

enum TransportType : uint32_t {
    NONE = 0x0,   // 00000
    TCP = 0x1,    // 00001
    LOCAL = 0x2,  // 00010
    UTCP = 0x4,   // 00100
    UDS = 0x8,    // 01000
    RTPS = 0x10   // 10000
};

/**
 * \brief This function sleeps the current thread.
 *
 * \param milliseconds Time in milliseconds that the thread will be sleeping.
 */
RPC_DllAPI void sleep(unsigned int milliseconds);

RPC_DllAPI uint32_t get_crc32(const std::vector<uint8_t>& data);

RPC_DllAPI uint32_t get_host_id();

RPC_DllAPI uint32_t get_process_id();

RPC_DllAPI std::string to_hex_string(uint32_t number);

}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_UTILS_UTILITIES_H_
