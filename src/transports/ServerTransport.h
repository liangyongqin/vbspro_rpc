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

#ifndef INCLUDE_RPC_TRANSPORTS_SERVERTRANSPORT_H_
#define INCLUDE_RPC_TRANSPORTS_SERVERTRANSPORT_H_

#include <iostream>
#include <mutex>
#include <utils/RpcLog.h>
#include <utils/RpcReturnCode.hpp>
#include <utils/Statinfo.h>

namespace vbs {
namespace rpc {

namespace server {
class RpcServerTransportManager;
}

namespace transport {

class Session {
 public:
    Session() {};

    virtual ~Session() {};

    inline void lock() { mutex_.lock(); }

    inline void unlock() { mutex_.unlock(); }

    virtual int32_t sync_send(void* data, size_t dataLength) = 0;

    virtual int32_t sync_recv(char* buffer, size_t bufferLength, size_t& dataToRead) = 0;

    virtual int32_t async_send(void* data, size_t dataLength) = 0;

 protected:
    std::mutex mutex_;
};

class ServerTransport {
 public:
    ServerTransport(server::RpcServerTransportManager* manager) : m_manager(manager) {};

    virtual ~ServerTransport() {};

    virtual int32_t run() = 0;

    virtual void stop() = 0;

    virtual int32_t sync_send(void* data, size_t dataLength, Session* session) = 0;

    virtual int32_t sync_recv(char* buffer, size_t bufferLength, size_t& dataToRead, Session* session) = 0;

    virtual int32_t async_send(void* data, size_t dataLength, Session* session) = 0;

 public:
    server::RpcServerTransportManager* m_manager;
};

}  // namespace transport
}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_TRANSPORTS_SERVERTRANSPORT_H_
