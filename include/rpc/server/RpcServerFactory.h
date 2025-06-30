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

#ifndef INCLUDE_RPC_SERVER_RPCSERVERFACTORY_H_
#define INCLUDE_RPC_SERVER_RPCSERVERFACTORY_H_

#include <unordered_map>
#include <mutex>
#include "../rpc_dll.h"
#include "RpcServer.h"

namespace vbs {
namespace rpc {

class RPC_DllAPI RpcServerFactory {
 public:
    RpcServerFactory();

    virtual ~RpcServerFactory();

    /**
     * Create a RPC server.
     *
     * This server needs to register a server implementation object.
     *
     * @param XML_path     the path of XML to be loaded
     * @param profile_name the profile name of server in the XML
     * @return a pointer to the created server, otherwise nullptr
     */
    static RpcServer* CreateRpcServer(const std::string& XML_path, const std::string& profile_name) {
        return CreateRpcServerInternal(nullptr, nullptr, XML_path, profile_name);
    }

    /**
     * Create a RPC server with init and deinit user callback
     *
     * This server needs to register a server implementation object.
     *
     * @param XML_path     the path of XML to be loaded
     * @param profile_name the profile name of server in the XML
     * @param init_func    the callback function triggered when the number of connected clients changes from 0 to 1
     * @param deinit_func  The callback function triggered when the number of connected clients changes from 1 to 0
     * @return a pointer to the created server, otherwise nullptr
     */

    static RpcServer* CreateRpcServer(const std::string& XML_path, const std::string& profile_name,
                                      server::init_callback init_func, server::deinit_callback deinit_func) {
        return CreateRpcServerInternal(nullptr, nullptr, XML_path, profile_name, std::move(init_func),
                                       std::move(deinit_func));
    }
    /**
     * AD version
     * ----------
     * Create a RPC server.
     *
     * This server needs to register a service callback function.
     *
     * @param XML_path     the path of XML to be loaded
     * @param profile_name the profile name of server in the XML
     * @return a pointer to the created server, otherwise nullptr
     */
    template <typename RequestType, typename ResponseType>
    static RpcServer* CreateRpcServer(const std::string& XML_path, const std::string& profile_name) {
        return CreateRpcServerInternal(new RequestType(), new ResponseType(), XML_path, profile_name);
    }

    /**
     * Destroy a RPC server.
     *
     * This interface will stop the server, free the memory and set the pointer to nullptr.
     *
     * @param srv the pointer to the RPC server that needs to be destoryed
     */
    static void DestroyRpcServer(RpcServer*& srv);

 protected:
    static RpcServer* CreateRpcServerInternal(RpcMessageType* req, RpcMessageType* res, const std::string& XML_path,
                                              const std::string& profile_name,
                                              server::init_callback init_func = nullptr,
                                              server::deinit_callback deinit_func = nullptr);

    static server::ServerMB* CreateServerMB(const std::string& service_name, uint32_t trans_type,
                                            const std::string& ip_address, uint32_t threadpool_size, bool discovery,
                                            const std::string& remote_address, uint32_t discovery_trans_type);

    static void DestroyServerMB(server::ServerMB* MB);

 protected:
    static std::mutex server_factory_mutex;
    static std::unordered_map<std::string, server::ServerMB*> MB_table;
};

}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_SERVER_RPCSERVERFACTORY_H_
