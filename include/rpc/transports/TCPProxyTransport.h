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

#ifndef INCLUDE_RPC_TRANSPORTS_TCPPROXYTRANSPORT_H_
#define INCLUDE_RPC_TRANSPORTS_TCPPROXYTRANSPORT_H_

#include <ecdr/Cdr.h>

#include <string>
#include <memory>
#include <iostream>
#include <mutex>
#include <condition_variable>

#include "../xmlparser/RpcXmlParser.h"
#include "../rpc_dll.h"
#include "ProxyTransport.h"

namespace vbs {
namespace rpc {
namespace transport {

class RpcAsyncTask;
class RpcAsyncTaskQueue;

class TCPProxyTransportHandler;
class UNIXProxyTransportHandler;
/*!
 * @brief This class represents a TCP transport. It must be used by TCP clients.
 * @ingroup TRANSPORTMODULE
 */
class TCPProxyTransport : public vbs::rpc::transport::ProxyTransport {
 protected:
    std::string m_server_ip;
    std::string serverAddress_;
    TCPProxyTransportHandler* m_handlerInfo;
    UNIXProxyTransportHandler* m_unixhandlerInfo;
    vbs::rpc::TransportType transportType;

 public:
    /*!
     * @brief Default constructor.
     * @param serverAddress Server address.
     */
    RPC_DllAPI TCPProxyTransport(const char* const& serverAddress);

    /*!
     * @brief Default constructor.
     * @param serverAddress Server address.
     * @param serverAddress Server port.
     */
    RPC_DllAPI TCPProxyTransport(const char* const&, const char* const& serverPort);
    /*!
     * @brief Default constructor.
     */
    RPC_DllAPI TCPProxyTransport() : m_handlerInfo(NULL), m_unixhandlerInfo(NULL), transportType(TransportType::TCP) {};
    //! \brief Default destructor.
    virtual RPC_DllAPI ~TCPProxyTransport();

    /*!
     * @brief Connection with a TCP server Success.
     * @return true if the operation is successful, false otherwise.
     */
    virtual RPC_DllAPI void connect_success() { this->connect_flag = 1; }
    virtual RPC_DllAPI void connect_fail() { this->connect_flag = 0; }

    /*!
     * @brief Starts a TCP connection with a TCP server in Init.
     * @return true if the operation is successful, false otherwise.
     */
    RPC_DllAPI virtual bool initconnect();

    /*!
     * @brief Starts a TCP connection with a TCP server.
     * @return true if the operation is successful, false otherwise.
     */
    RPC_DllAPI virtual bool connect();

    /*!
     * @brief Sends an TCP message to the server.
     * @param buffer Buffer containing the TCP message.
     * @param bufferSize Size of the buffer.
     * @return true if the operation is successful, false otherwise.
     */
    RPC_DllAPI virtual bool send(const void* buffer, const size_t bufferSize);

    /*!
     * @brief Receives a TCP message from the server.
     * @param buffer Buffer that will contain the TCP message.
     * @param bufferSize Size of the buffer.
     * @param dataToRead Number of bytes received.
     * @return -1 if the operation fails.
     */
    RPC_DllAPI virtual int32_t receive(void* buffer, const size_t bufferSize, size_t& dataToRead);
    RPC_DllAPI virtual void close_sockfd();

    RPC_DllAPI virtual void shutdown();

    RPC_DllAPI virtual bool reconnect();

    /*!
     * @brief
     * @return
     */
    RPC_DllAPI virtual void handle_recv();

    RPC_DllAPI int32_t sync_send(const char* const interface_name, const char* const operation_name,
                                 const vbs::rpc::RpcMessageType* request, vbs::rpc::RpcMessageType* response,
                                 std::chrono::nanoseconds expire);

    RPC_DllAPI int32_t async_send(const char* const interface_name, const char* const operation_name,
                                  const vbs::rpc::RpcMessageType* request,
                                  std::function<void(int32_t, vbs::rpc::RpcMessageType*)> func,
                                  std::chrono::nanoseconds expire);

    RPC_DllAPI int32_t sync_send(const char* const interface_name, const char* const operation_name,
                                 const vbs::rpc::RpcMessageType* request, vbs::rpc::RpcMessageType* response,
                                 int32_t expire);

    RPC_DllAPI int32_t async_send(const char* const interface_name, const char* const operation_name,
                                  const vbs::rpc::RpcMessageType* request,
                                  std::function<void(int32_t, vbs::rpc::RpcMessageType*)> func, int32_t expire);

    RPC_DllAPI int32_t event_register(const char* interface_name, const char* operation_name,
                                      std::function<void(int32_t, vbs::rpc::RpcMessageType*)> func);

    RPC_DllAPI int32_t fire_forget_send(const char* interface_name, const char* operation_name,
                                        const vbs::rpc::RpcMessageType* request);

    RPC_DllAPI void heartbeat(int32_t interval, int32_t threshold_count);

    RPC_DllAPI void clean_async();

    RPC_DllAPI void clean_sync();

    RPC_DllAPI void client_offline(const char* interface_name);

 private:
    int32_t async_send_handle(std::string interface_name, std::string operation_name,
                              std::function<void(int32_t, vbs::rpc::RpcMessageType*)> func,
                              std::chrono::nanoseconds expire, uint32_t seq, char* send_buffer, size_t send_size);
};

}  // namespace transport
}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_TRANSPORTS_TCPPROXYTRANSPORT_H_
