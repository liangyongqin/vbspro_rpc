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

#ifndef INCLUDE_RPC_SERVER_RPCSERVERTYPES_H_
#define INCLUDE_RPC_SERVER_RPCSERVERTYPES_H_

#include "../utils/Messages.h"
#include "../utils/RpcDataType.hpp"
#include "../utils/RpcLog.h"

namespace vbs {
namespace rpc {

enum class StreamStatus : int8_t { CONTINUE = 0, COMPLETE };

enum class RequestMode : int8_t { SYNC = 0, ASYNC, FIRE_AND_FORGET, EVENT, RESET };

class ServerContext {
 public:
    ServerContext(uint32_t conn_id, uint32_t req_id, RequestMode req_mode)
        : conn_id(conn_id), req_id(req_id), req_mode(req_mode) {}

    ~ServerContext() {}

 public:
    uint32_t conn_id;
    uint32_t req_id;
    RequestMode req_mode;
};

namespace server {
using exception_callback = std::function<void(int32_t error_number, uint32_t conn_id)>;
using service_callback =
    std::function<void(uint32_t conn_id, RequestMode req_mode, RpcMessageType* request, RpcMessageType* response)>;
using service_callback_ret =
    std::function<int32_t(uint32_t conn_id, RequestMode req_mode, RpcMessageType* request, RpcMessageType* response)>;
using ServiceCallback = std::function<void(ServerContext* context, RpcMessageType* request, RpcMessageType* response)>;
using ServiceCallbackWithRet =
    std::function<int32_t(ServerContext* context, RpcMessageType* request, RpcMessageType* response)>;
using init_callback = std::function<int32_t()>;
using deinit_callback = std::function<void()>;
}  // namespace server

template <typename FUNC>
#if __cplusplus >= 201703L
using RetType = typename std::invoke_result<FUNC, uint32_t, RequestMode, RpcMessageType*, RpcMessageType*>::type;
#else
using RetType = typename std::result_of<FUNC(uint32_t, RequestMode, RpcMessageType*, RpcMessageType*)>::type;
#endif

template <typename FUNC, typename RET>
using CheckRet = typename std::enable_if<std::is_same<RetType<FUNC>, RET>::value>::type;

template <typename FUNC>
#if __cplusplus >= 201703L
using ServiceCallbackRetType =
    typename std::invoke_result<FUNC, ServerContext*, RpcMessageType*, RpcMessageType*>::type;
#else
using ServiceCallbackRetType = typename std::result_of<FUNC(ServerContext*, RpcMessageType*, RpcMessageType*)>::type;
#endif

template <typename FUNC, typename RET>
using CheckServiceCallbackRet = typename std::enable_if<std::is_same<ServiceCallbackRetType<FUNC>, RET>::value>::type;

}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_SERVER_RPCSERVERTYPES_H_
