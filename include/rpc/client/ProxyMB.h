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

#ifndef INCLUDE_RPC_CLIENT_PROXYMB_H_
#define INCLUDE_RPC_CLIENT_PROXYMB_H_

#include "../xmlparser/RpcXmlParser.h"
#include "RpcClient.h"

namespace vbs {
namespace rpc {

enum class RpcDiscoveryType : int8_t;
class RpcDiscoveryMessageType;
class RpcDiscoveryProxy;

namespace strategy {
class ThreadPoolStrategy;
}

namespace transport {
class ProxyTransport;
}

class RPCUSERDllExport ProxyMB {
 public:
    ProxyMB();

    ProxyMB(vbs::rpc::rpcxml::RpcXMLParser& rpcConfig);

    //! @brief Destructor.
    virtual ~ProxyMB();

    vbs::rpc::RpcClient* CreateRpcClient(const std::string& client_name);

    void init_transport();

    void RegisterRpcClient(const std::string& client_name, std::function<vbs::rpc::RpcClient*()> creator);

    void NotifyAllClientException(int32_t error_number);

    void Delete_Proxy();

    template <typename T>
    void registerClass(const std::string& className) {
        std::lock_guard<std::mutex> lock(classRegistry_lock);
        classRegistry_[className] = []() -> vbs::rpc::RpcMessageType* {
            return new T();
        };
    }

    vbs::rpc::RpcMessageType* createInstance(const std::string& className) {
        auto it = classRegistry_.find(className);
        if (it != classRegistry_.end()) {
            return it->second();
        }
        return nullptr;  // Class not found
    }

    // 清除所有已注册的类及其实例
    void clearClassRegistry() {
        std::lock_guard<std::mutex> lock(classRegistry_lock);
        for (auto& pair : classRegistry_) {
            vbs::rpc::RpcMessageType* instance = pair.second();  // 获取实例
            delete instance;                                     // 删除实例
        }

        classRegistry_.clear();  // 清除 classRegistry_
    }

    TransportType transport_type;
    vbs::rpc::transport::ProxyTransport* transport = NULL;
    vbs::rpc::strategy::ThreadPoolStrategy* pool = NULL;
    bool discovery_flag = false;
    uint32_t discovery_transport = 0;
    uint32_t find_success = -1;
    uint32_t host_id = -1;
    std::map<std::string, std::function<vbs::rpc::RpcClient*()>> ClientRegistry;
    std::map<std::string, std::function<vbs::rpc::RpcMessageType*()>> classRegistry_;
    std::mutex classRegistry_lock;
    std::string m_proxyName;
    std::string m_serverip;
    std::string m_discovery_remote_addr;
    vbs::rpc::RpcDiscoveryProxy* m_discovery_proxy;
    int32_t m_heartbeat_interval;
    int32_t m_heartbeat_threshold_count;
};

} /* namespace rpc */
} /* namespace vbs */
#endif  // INCLUDE_RPC_CLIENT_PROXYMB_H_
