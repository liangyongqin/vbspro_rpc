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

#ifndef INCLUDE_RPC_TRANSPORTS_LOCALSERVERTRANSPORT_H_
#define INCLUDE_RPC_TRANSPORTS_LOCALSERVERTRANSPORT_H_

#include <string>
#include <mutex>
#include <set>
#include "ServerTransport.h"

namespace vbs {
namespace rpc {

namespace transport {

class LocalSession;
class LocalTransportHandler;

class LocalServerTransport : public ServerTransport {
 public:
    LocalServerTransport(server::RpcServerTransportManager* manager, const std::string& path, uint32_t threadpool_size);

    virtual ~LocalServerTransport();

    int32_t run() override;

    void stop() override;

    int32_t sync_send(void* data, size_t dataLength, Session* session) override;

    int32_t sync_recv(char* buffer, size_t bufferLength, size_t& dataToRead, Session* session) override;

    int32_t async_send(void* data, size_t dataLength, Session* session) override;

    std::string& path();

 private:
    void start_accept();

    void start_recv(LocalSession* local_session, uint32_t local_cnt);

 private:
    uint32_t m_local_cnt;
    std::string m_path;
    std::mutex m_mutex;
    std::set<LocalSession*> m_session_set;
    LocalSession* m_accepting_session;
    LocalTransportHandler* m_handler;
};

}  // namespace transport
}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_TRANSPORTS_LOCALSERVERTRANSPORT_H_
