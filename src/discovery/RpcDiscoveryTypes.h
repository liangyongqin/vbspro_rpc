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

#ifndef INCLUDE_RPC_DISCOVERY_TYPES_H_
#define INCLUDE_RPC_DISCOVERY_TYPES_H_

#include <cstdint>
#include <string>
#include <utils/Utilities.h>

namespace vbs {
namespace rpc {

#define RPC_MANAGER_PATH "/tmp/RpcManager"

enum class RpcDiscoveryType : int8_t {
    FIND = 0,
    REGISTER,
    UNREGISTER,
    OFFER,
    STOP_OFFER,
    FAIL,
    HEARTBEAT,
};

struct AddressInfo {
    TransportType type;
    std::string address;
};

}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_DISCOVERY_TYPES_H_
