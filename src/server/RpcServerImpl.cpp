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

#include <server/RpcServerImpl.h>
#include <server/RpcServer.h>
#include "RpcServerStruct.h"

namespace vbs {
namespace rpc {
namespace server {

IDL_information::IDL_information(RpcMessageType* request, RpcMessageType* response)
    : service_func(nullptr), service_func_ret(nullptr), request(request), response(response) {}

IDL_information::~IDL_information() {
    if (request != nullptr) {
        delete request;
    }
    if (response != nullptr) {
        delete response;
    }
}

RpcServerImpl::RpcServerImpl(std::string profile_name)
    : profile_name(std::move(profile_name)), srv(nullptr), exception_func(nullptr) {}

RpcServerImpl::~RpcServerImpl() {
    for (const auto& idl_ins : IDL_table) {
        delete idl_ins.second;
    }
}

}  // namespace server
}  // namespace rpc
}  // namespace vbs
