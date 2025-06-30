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

#ifndef INCLUDE_RPC_DISCOVERY_INTERFACES_H_
#define INCLUDE_RPC_DISCOVERY_INTERFACES_H_

#include <cstdint>
#include "../rpc_dll.h"
#include "RpcDiscoveryMessages.h"

namespace vbs {
namespace rpc {

using find_callback = std::function<int32_t(RpcFindMessage& find_info, RpcOfferMessage& offer_info)>;
using offer_callback = std::function<int32_t(RpcOfferMessage& offer_info)>;
using stop_offer_callback = std::function<int32_t(RpcStopOfferMessage& stop_offer_info)>;

}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_DISCOVERY_INTERFACES_H_
