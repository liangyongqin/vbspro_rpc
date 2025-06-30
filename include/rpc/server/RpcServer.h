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

#ifndef INCLUDE_RPC_SERVER_RPCSERVER_H_
#define INCLUDE_RPC_SERVER_RPCSERVER_H_

#include "../rpc_dll.h"
#include "../utils/Utilities.h"
#include "RpcServerImpl.h"
#include "RpcServerBase.h"

namespace vbs {
namespace rpc {

enum class ServerVersion : int8_t { NORMAL = 0, AD };

class RPC_DllAPI RpcServer : public server::RpcServerBase {
    friend class RpcServerFactory;

 protected:
    RpcServer(server::ServerMB* MB, std::string profile_name, std::string interface_name, uint32_t event_depth,
              server::init_callback init_func, server::deinit_callback deinit_func);

    RpcServer(server::ServerMB* MB, RpcMessageType* request, RpcMessageType* response, std::string interface_name);

    virtual ~RpcServer();

    int32_t set_callback_void(server::service_callback func);

    int32_t set_callback_ret(server::service_callback_ret func);

    int32_t send_async_internal(uint32_t conn_id, uint32_t req_id, std::string operation_name, RpcMessageType* response,
                                bool with_ret, int32_t ret_val, StreamStatus end_flag);

    int32_t send_event_internal(uint32_t conn_id, std::string operation_name, RpcMessageType* event, bool is_unicast);

 public:
    /**
     * Register the server implementation object to this RPC server.
     *
     * The lifetime of this server implementation object should not be shorter than the lifetime
     * of the RPC server to which it is bound.
     *
     * @param impl the pointer to the server implementation object that need to be registered
     * @return OK if success, otherwise an error number
     */
    int32_t register_impl(server::RpcServerImpl* impl);

    /**
     * AD version
     * ----------
     * Register the service callback function to this RPC server. It support two kinds of return
     * value: void and int32_t.
     *
     * @param func the function object that need to be registered
     * @return OK if success, otherwise an error number
     */
    template <typename Func, CheckRet<Func, void>* = nullptr>
    int32_t register_impl(Func func) {
        return set_callback_void(func);
    }

    template <typename Func, CheckRet<Func, int32_t>* = nullptr>
    int32_t register_impl(Func func) {
        return set_callback_ret(func);
    }

    /**
     * Unregister the server implementation object of this RPC server.
     *
     * @param impl the pointer to the server implementation object that need to be unregistered
     * @return OK if success, otherwise an error number
     */
    int32_t unregister_impl(server::RpcServerImpl* impl);

    /**
     * AD version
     * ----------
     * Unregister the service callback function of this RPC server.
     *
     * @return OK if success, otherwise an error number
     */
    int32_t unregister_impl();

    /**
     * Send a response for an asynchronous request.
     *
     * This interface allows user to send responses at any time that is preferred. That means this
     * interface can be called outside the user callback function.
     * This interface is available for user to send stream responses. User can call this interface
     * for several times and the number of this responses is dependent on "end_flag" which has the
     * value "CONTINUE/COMPLETE". Sending stream responses alternately with other operation of this
     * server is also allowed.
     * The connection id is a handle to identify requests from different clients. This parameter is
     * provided in the user callback function. User should record this value to determine to which
     * client they want to reply.
     *
     * @param conn_id        the handle of different connections
     * @param req_id         the handle of different request from same connection
     * @param operation_name the name of the operation to which the response should be sent
     * @param response       the pointer to the response which is created and managed by the user
     * @param end_flag       the flag of whether stop sending response or not
     * @param ret_val        the return status of this response
     * @return OK if success, otherwise an error number
     */
    int32_t send_async(uint32_t conn_id, uint32_t req_id, std::string operation_name, RpcMessageType* response,
                       int32_t ret_val, StreamStatus end_flag);

    /**
     * This interface is used if the req_id is not set.
     */
    int32_t send_async(uint32_t conn_id, std::string operation_name, RpcMessageType* response, int32_t ret_val,
                       StreamStatus end_flag);

    /**
     * This interface is used if the return status is void.
     */
    int32_t send_async(uint32_t conn_id, uint32_t req_id, std::string operation_name, RpcMessageType* response,
                       StreamStatus end_flag);

    /**
     * This interface is used if the return status is void and req_id is not set.
     */
    int32_t send_async(uint32_t conn_id, std::string operation_name, RpcMessageType* response, StreamStatus end_flag);

    /**
     * This interface is used if there is no response type.
     */
    int32_t send_async(uint32_t conn_id, uint32_t req_id, std::string operation_name, int32_t ret_val,
                       StreamStatus end_flag);

    /**
     * This interface is used if there is no response type and req_id is not set.
     */
    int32_t send_async(uint32_t conn_id, std::string operation_name, int32_t ret_val, StreamStatus end_flag);

    /**
     * This interface is used if the return status is void and there is no response type.
     */
    int32_t send_async(uint32_t conn_id, uint32_t req_id, std::string operation_name, StreamStatus end_flag);

    /**
     * This interface is used if the return status is void and there is no response type and req_id is not set.
     */
    int32_t send_async(uint32_t conn_id, std::string operation_name, StreamStatus end_flag);

    /**
     * AD version
     * ----------
     * This interface is for AD for which the operation name is not needed.
     */
    int32_t send_async(uint32_t conn_id, RpcMessageType* response, int32_t ret_val, StreamStatus end_flag);

    /**
     * AD version
     * ----------
     * This interface is for AD for which the operation name is not needed and the return status is void.
     */
    int32_t send_async(uint32_t conn_id, RpcMessageType* response, StreamStatus end_flag);

    /**
     * send event to all the clients that registered this server
     *
     * @param operation_name the name of the operation to which the event should be sent
     * @param event          pointer to the event which is created and managed by the user
     * @return OK if success, otherwise an error number
     */
    int32_t send_event(std::string operation_name, RpcMessageType* event);

    /**
     * send event to one client that registered this server
     *
     * @param conn_id        the handle of different connections
     * @param operation_name the name of the operation to which the event should be sent
     * @param event          pointer to the event which is created and managed by the user
     * @return OK if success, otherwise an error number
     */
    int32_t send_event(uint32_t conn_id, std::string operation_name, RpcMessageType* event);

 private:
    uint32_t event_depth;
    std::string profile_name;
    ServerVersion version;
};

}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_SERVER_RPCSERVER_H_
