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

#include <utils/RpcLog.h>
#include <utils/RpcReturnCode.hpp>
#include <server/RpcServerFactory.h>
#include <xmlparser/RpcXmlParser.h>
#include "ServerMB.h"

namespace vbs {
namespace rpc {

std::mutex RpcServerFactory::server_factory_mutex;
std::unordered_map<std::string, server::ServerMB*> RpcServerFactory::MB_table;

RpcServerFactory::RpcServerFactory() {}

RpcServerFactory::~RpcServerFactory() {}

server::ServerMB* RpcServerFactory::CreateServerMB(const std::string& service_name, uint32_t trans_type,
                                                   const std::string& ip_address, uint32_t threadpool_size,
                                                   bool discovery, const std::string& remote_address,
                                                   uint32_t discovery_trans_type) {
    int32_t ret = 0;
    server::ServerMB* MB = nullptr;

    if (MB_table.count(service_name) != 0) {
        RpcLogInfo(RPC_SERVER, "server manage block exists: " << service_name);
        return MB_table[service_name];
    }

    try {
        MB = new server::ServerMB(service_name);
    } catch (...) {
        RpcLogError(RPC_SERVER, ReturnMessage::INITIALIZE_ERROR, "new server manage block fail");
        return nullptr;
    }

    ret = MB->run(trans_type, ip_address, threadpool_size, discovery, remote_address, discovery_trans_type);
    if (ret != ReturnMessage::OK) {
        RpcLogError(RPC_SERVER, ret, "run server manage block fail");
        delete MB;
        return nullptr;
    }

    MB_table[service_name] = MB;

    RpcLogInfo(RPC_SERVER, "server manage block is created: " << service_name);

    return MB;
}

void RpcServerFactory::DestroyServerMB(server::ServerMB* MB) {
    if (MB->srv_table.size() != 0) {
        RpcLogInfo(RPC_SERVER, "server manage block is still in use: " << MB->service_name);
        return;
    }

    MB_table.erase(MB->service_name);

    MB->stop();

    delete MB;

    RpcLogInfo(RPC_SERVER, "destroy server manage block success");
}

RpcServer* RpcServerFactory::CreateRpcServerInternal(RpcMessageType* req, RpcMessageType* res,
                                                     const std::string& XML_path, const std::string& profile_name,
                                                     server::init_callback init_func,
                                                     server::deinit_callback deinit_func) {
    //false: EEA, true: AD
    int32_t ret = 0;
    bool with_type = (req != nullptr || res != nullptr) ? true : false;
    RpcServer* srv = nullptr;
    server::ServerMB* MB = nullptr;

    rpcxml::RpcXMLParser rpcConfig(XML_path);

    ret = rpcConfig.RpcXML_Init_Server(profile_name);
    if (ret != ReturnMessage::OK) {
        RpcLogError(RPC_SERVER, ret, "init xml fail");
        if (with_type) {
            delete req;
            delete res;
        }
        return nullptr;
    }

    std::unique_lock<std::mutex> lock(server_factory_mutex);

    MB = CreateServerMB(rpcConfig.RpcXML_Server_get_service(), rpcConfig.RpcXML_Server_get_transport(),
                        rpcConfig.RpcXML_Server_get_ip(), rpcConfig.RpcXML_Server_get_threadpool_size(),
                        rpcConfig.RpcXML_Server_get_discovery_enable(),
                        rpcConfig.RpcXML_Server_get_discovery_remote_address(),
                        rpcConfig.RpcXML_Server_get_discovery_transport());
    if (MB == nullptr) {
        RpcLogError(RPC_SERVER, ReturnMessage::SERVER_INTERNAL_ERROR, "create server manage block fail");
        delete req;
        delete res;
        return nullptr;
    }

    try {
        if (with_type) {
            srv = new RpcServer(MB, req, res, rpcConfig.RpcXML_Server_get_class());
        } else {
            srv =
                new RpcServer(MB, profile_name, rpcConfig.RpcXML_Server_get_class(),
                              rpcConfig.RpcXML_Server_get_event_depth(), std::move(init_func), std::move(deinit_func));
        }
    } catch (...) {
        RpcLogError(RPC_SERVER, ReturnMessage::SERVER_INTERNAL_ERROR, "create server fail");
        DestroyServerMB(MB);
        delete req;
        delete res;
        return nullptr;
    }

    return srv;
}

void RpcServerFactory::DestroyRpcServer(RpcServer*& srv) {
    server::ServerMB* MB = nullptr;

    if (srv == nullptr) {
        return;
    }

    std::unique_lock<std::mutex> lock(server_factory_mutex);

    MB = srv->MB;

    srv->stop();

    delete srv;

    srv = nullptr;

    DestroyServerMB(MB);
}

}  // namespace rpc
}  // namespace vbs
