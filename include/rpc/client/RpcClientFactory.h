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

#ifndef INCLUDE_RPC_CLIENT_RPCCLIENTFACTORY_H_
#define INCLUDE_RPC_CLIENT_RPCCLIENTFACTORY_H_

#include "ProxyMB.h"
#include "RpcClient.h"
#include "../xmlparser/RpcXmlParser.h"
#include "../rpc_dll.h"

#include <iostream>
#include <cstring>
#include <map>
#include <functional>

namespace vbs {
namespace rpc {

namespace client {
// 工厂类，负责创建不同类型的 Rpc 客户端
class RPC_DllAPI RpcClientFactory {
 public:
    RpcClientFactory() {};

    virtual ~RpcClientFactory() = default;

    static ProxyMB* CreateRpcProxyMB(const std::string& proxy_name);

    static size_t erase_RpcProxyMB(const std::string proxy_name);

    static void RegisterRpcProxyMB(const std::string& proxy_name, std::function<ProxyMB*()> creator);

    static void DestroyRpcClient(RpcClient* cli);

    template <typename req, typename res>
    static RpcClient* CreateRpcClient(const std::string& profile_file_name, const std::string& profile_name) {
        std::lock_guard<std::mutex> lock(vbs::rpc::client::RpcClientFactory::m_clientregister);
        vbs::rpc::rpcxml::RpcXMLParser rpcConfig(profile_file_name);
        if (rpcConfig.RpcXML_Init_Client(profile_name) != vbs::rpc::ReturnMessage::OK) {
            RpcLogError(RPC_CLIENT, vbs::rpc::ReturnMessage::XML_INIT, "load xml err in client init");
            return NULL;
        }

        std::string Proxy_Name = rpcConfig.RpcXML_Client_get_proxy();
        ProxyMB* ProxyMB_Obj = nullptr;
        RpcLogInfo(RPC_CLIENT, "Create Rpc Client MB");
        ProxyMB_Obj = CreateRpcProxyMB(Proxy_Name);
        if (ProxyMB_Obj == nullptr) {
            RpcLogInfo(RPC_CLIENT, "Create Rpc Proxy MB: new Proxy MB");
            try {
                ProxyMB_Obj = new ProxyMB(rpcConfig);
            } catch (const std::exception& ex) {
                RpcLogError(RPC_CLIENT, vbs::rpc::ReturnMessage::CATCH_EXCEPTION,
                            "create Proxy MB caught exception: " << ex.what());
                return NULL;
            } catch (...) {
                RpcLogError(RPC_CLIENT, vbs::rpc::ReturnMessage::CATCH_EXCEPTION,
                            "create Proxy MB caught exception but not std::exception");
                return NULL;
            }

            std::function<ProxyMB*()> func = [ProxyMB_Obj]() {
                return ProxyMB_Obj;
            };
            RpcLogInfo(RPC_CLIENT, "Create Rpc Proxy MB: register Proxy MB");
            RegisterRpcProxyMB(Proxy_Name, std::move(func));
        }

        //???? add profile init
        std::string interface_cfg = rpcConfig.RpcXML_Client_get_class();
        std::string operation_cfg = "operation";

        RpcClient* RetRpcClient = ProxyMB_Obj->CreateRpcClient(interface_cfg);
        if (RetRpcClient == nullptr) {
            RetRpcClient = new vbs::rpc::RpcClient(*ProxyMB_Obj->transport, interface_cfg);
            std::function<RpcClient*()> client_func = [RetRpcClient]() {
                return RetRpcClient;
            };
            RetRpcClient->set_proxyMB(ProxyMB_Obj);
            ProxyMB_Obj->RegisterRpcClient(interface_cfg, std::move(client_func));

            std::string class_name = interface_cfg + operation_cfg;
            ProxyMB_Obj->registerClass<res>(class_name);
        }

        return RetRpcClient;
    }

    virtual RpcClient* CreateRpcClient(const std::string& profile_file_name, const std::string& profile_name);
    static std::mutex m_clientregister;
    static std::mutex m_clientregister_notify;

 private:
    static std::map<std::string, std::function<ProxyMB*()>> ProxyMBRegistry;
};

}  // namespace client
}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_CLIENT_RPCCLIENTFACTORY_H_
