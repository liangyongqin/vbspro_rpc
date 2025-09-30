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

#include <functional>
#include <memory>
#include <ecdr/Cdr.h>
#include <asio.hpp>
#include <utils/RpcLog.h>
#include <utils/Messages.h>
#include "RpcServerTransportManager.h"
#include "ServerMB.h"
#include "../transports/TCPServerTransport.h"
#include "../transports/LocalServerTransport.h"
#include "../transports/UTCPServerTransport.h"
#include "../transports/UDSServerTransport.h"
#include "../transports/RTPSServerTransport.h"

namespace vbs {
namespace rpc {
namespace server {

class RpcServerThreadPool {
 public:
    RpcServerThreadPool(uint32_t pool_size) : pool_size_(pool_size), io_contexts_(pool_size) {}

    ~RpcServerThreadPool() {}

    void run() {
        for (uint32_t i = 0; i < pool_size_; i++) {
            work_.emplace_back(asio::make_work_guard(io_contexts_[i]));
            threads_.emplace_back([this, i]() {
#if defined(__unix__)
                std::string thread_name = "RPCSworker" + std::to_string(i);
                (void)pthread_setname_np(pthread_self(), thread_name.c_str());
#endif  // defined(__unix__)
                io_contexts_[i].run();
            });
        }
    }

    void stop() {
        for (auto& io_context : io_contexts_) {
            io_context.stop();
        }
        for (auto& thread : threads_) {
            thread.join();
        }
    }

    void post(int32_t length, uint32_t conn_id, uint32_t req_id, std::string session_id,
              std::function<void(int32_t, uint32_t, uint32_t, std::string)> task) {
        auto& io_context = io_contexts_[conn_id % pool_size_];
        asio::post(io_context, std::bind(task, length, conn_id, req_id, session_id));
    }

    void post(uint32_t conn_id, std::string session_id, std::function<void(uint32_t, std::string)> task) {
        auto& io_context = io_contexts_[conn_id % pool_size_];
        asio::post(io_context, std::bind(task, conn_id, session_id));
    }

 private:
    uint32_t pool_size_;
    std::vector<std::thread> threads_;
    std::vector<asio::io_context> io_contexts_;
    std::vector<asio::executor_work_guard<asio::io_context::executor_type>> work_;
};

RpcServerTransportManager::RpcServerTransportManager(server::ServerMB* MB)
    : m_trans_type(0),
      m_conn_cnt(0),
      m_MB(MB),
      m_pool(nullptr),
      m_tcp_transport(nullptr),
      m_local_transport(nullptr),
      m_utcp_transport(nullptr),
#if !defined(_WIN32)
      m_uds_transport(nullptr),
#endif
      m_rtps_transport(nullptr) {
}

RpcServerTransportManager::~RpcServerTransportManager() {}

int32_t RpcServerTransportManager::run(uint32_t trans_type, const std::string& ip_address, uint32_t threadpool_size) {
    int32_t ret = 0;

    if ((trans_type & TransportType::UTCP) || (trans_type & TransportType::UDS) || (trans_type & TransportType::RTPS)) {
        ret = this->create_threadpool(threadpool_size);
        if (ret != ReturnMessage::OK) {  // LCOV_EXCL_START
            RpcLogError(RPC_SERVER, ret, "create threadpool fail");
            return ret;
        }  // LCOV_EXCL_STOP
    }

    if (trans_type & TransportType::TCP) {
        ret = this->set_TCPTransport(ip_address, threadpool_size);
        if (ret != ReturnMessage::OK) {  // LCOV_EXCL_START
            this->remove_AllTransport();
            RpcLogError(RPC_SERVER, ret, "set TCP transport fail");
            return ret;
        }  // LCOV_EXCL_STOP
    }

    if (trans_type & TransportType::LOCAL) {
        ret = this->set_LocalTransport("/tmp/" + m_MB->service_name, threadpool_size);
        if (ret != ReturnMessage::OK) {  // LCOV_EXCL_START
            this->remove_AllTransport();
            RpcLogError(RPC_SERVER, ret, "set Local transport fail");
            return ret;
        }  // LCOV_EXCL_STOP
    }

    if (trans_type & TransportType::UTCP) {
        ret = this->set_UTCPTransport(ip_address);
        if (ret != ReturnMessage::OK) {  // LCOV_EXCL_START
            this->remove_AllTransport();
            RpcLogError(RPC_SERVER, ret, "set TCP transport fail");
            return ret;
        }  // LCOV_EXCL_STOP
    }

    if (trans_type & TransportType::UDS) {
        ret = this->set_UDSTransport("/tmp/" + m_MB->service_name);
        if (ret != ReturnMessage::OK) {  // LCOV_EXCL_START
            this->remove_AllTransport();
            RpcLogError(RPC_SERVER, ret, "set UDS transport fail");
            return ret;
        }  // LCOV_EXCL_STOP
    }

    if (trans_type & TransportType::RTPS) {
        ret = this->set_RTPSTransport(m_MB->service_name);
        if (ret != ReturnMessage::OK) {  // LCOV_EXCL_START
            this->remove_AllTransport();
            RpcLogError(RPC_SERVER, ret, "set RTPS transport fail");
            return ret;
        }  // LCOV_EXCL_STOP
    }

    m_trans_type = trans_type;

    return ReturnMessage::OK;
}

void RpcServerTransportManager::stop() {
    if (m_pool != nullptr) {
        m_pool->stop();
    }

    this->remove_AllTransport();

    this->destroy_threadpool();
}

int32_t RpcServerTransportManager::sync_send(const std::string& session_id, void* data, size_t dataLength) {
    transport::Session* session = nullptr;
    std::unique_lock<std::mutex> lock(m_mutex);

    if (m_session_map.count(session_id) == 0) {
        RpcLogError(RPC_SERVER, ReturnMessage::ILLEGAL_OPERATION, "session id does not exist: " << session_id);
        return ReturnMessage::ILLEGAL_OPERATION;  //TODO, FIXME, another errno in case stream send?
    }

    session = m_session_map[session_id].session;

    return session->sync_send(data, dataLength);
}

int32_t RpcServerTransportManager::async_send(const std::string& session_id, void* data, size_t dataLength) {
    transport::Session* session = nullptr;
    std::unique_lock<std::mutex> lock(m_mutex);

    if (m_session_map.count(session_id) == 0) {
        RpcLogError(RPC_SERVER, ReturnMessage::ILLEGAL_OPERATION, "session id does not exist: " << session_id);
        return ReturnMessage::ILLEGAL_OPERATION;
    }

    session = m_session_map[session_id].session;

    return session->async_send(data, dataLength);
}

int32_t RpcServerTransportManager::sync_recv(const std::string& session_id, char* buffer, size_t bufferLength,
                                             size_t& dataToRead) {
    transport::Session* session = nullptr;
    std::unique_lock<std::mutex> lock(m_mutex);

    if (m_session_map.count(session_id) == 0) {
        RpcLogError(RPC_SERVER, ReturnMessage::ILLEGAL_OPERATION, "session id does not exist: " << session_id);
        return ReturnMessage::ILLEGAL_OPERATION;
    }

    session = m_session_map[session_id].session;

    return session->sync_recv(buffer, bufferLength, dataToRead);
}

void RpcServerTransportManager::on_connection_created(const std::string& session_id, transport::Session* session) {
    std::unique_lock<std::mutex> lock(m_mutex);

    if (m_session_map.count(session_id) != 0) {
        RpcLogError(RPC_SERVER, ReturnMessage::ILLEGAL_OPERATION, "connection is already created: " << session_id);
        return;
    }

    m_conn_cnt = (m_conn_cnt > UINT32_MAX - 1) ? 1 : m_conn_cnt + 1;

    struct SessionInfo info(session, m_conn_cnt, 0);

    m_session_map[session_id] = info;

    RpcLogInfo(RPC_SERVER, "server create connection, session id: " << session_id << ", conn_id: " << m_conn_cnt);
}

void RpcServerTransportManager::on_message_received(const std::string& session_id, const unsigned char* data,
                                                    int32_t datalen) {
    uint32_t curr_conn_id = 0;
    uint32_t curr_req_id = 0;

    std::unique_lock<std::mutex> lock(m_mutex);

    if (m_session_map.count(session_id) == 0) {
        RpcLogError(RPC_SERVER, ReturnMessage::ILLEGAL_OPERATION, "connection has not been created: " << session_id);
        return;
    }

    m_session_map[session_id].req_cnt++;

    curr_conn_id = m_session_map[session_id].conn_id;
    curr_req_id = m_session_map[session_id].req_cnt;

    lock.unlock();

    std::shared_ptr<std::vector<char>> buffer = std::make_shared<std::vector<char>>(data, data + datalen);

    auto worker = [buffer = std::move(buffer), this](int32_t length, uint32_t conn_id, uint32_t req_id,
                                                     std::string session_id) {
        m_MB->service_entry(buffer->data(), length, conn_id, req_id, session_id);
    };

    m_pool->post(datalen, curr_conn_id, curr_req_id, session_id, worker);
}

void RpcServerTransportManager::on_connection_destroyed(const std::string& session_id, transport::Session*& session) {
    uint32_t curr_conn_id = 0;

    std::unique_lock<std::mutex> lock(m_mutex);

    if (m_session_map.count(session_id) == 0) {
        RpcLogError(RPC_SERVER, ReturnMessage::ILLEGAL_OPERATION, "connection has not been created: " << session_id);
        return;
    }

    session = m_session_map[session_id].session;
    curr_conn_id = m_session_map[session_id].conn_id;

    m_session_map.erase(session_id);

    lock.unlock();

    auto worker = [this](uint32_t conn_id, std::string session_id) {
        m_MB->disconnection_handle(conn_id, session_id);
    };

    m_pool->post(curr_conn_id, session_id, worker);
}

void RpcServerTransportManager::on_message_received(const std::string& session_id, char* header_buffer) {
    uint32_t curr_conn_id = 0;
    uint32_t curr_req_id = 0;

    std::unique_lock<std::mutex> lock(m_mutex);

    if (m_session_map.count(session_id) == 0) {
        RpcLogError(RPC_SERVER, ReturnMessage::ILLEGAL_OPERATION, "connection has not been created: " << session_id);
        return;
    }

    m_session_map[session_id].req_cnt++;

    curr_conn_id = m_session_map[session_id].conn_id;
    curr_req_id = m_session_map[session_id].req_cnt;

    lock.unlock();

    m_MB->service_entry(header_buffer, curr_conn_id, curr_req_id, session_id);
}

void RpcServerTransportManager::on_connection_destroyed(const std::string& session_id) {
    uint32_t curr_conn_id = 0;

    std::unique_lock<std::mutex> lock(m_mutex);

    if (m_session_map.count(session_id) == 0) {
        RpcLogError(RPC_SERVER, ReturnMessage::ILLEGAL_OPERATION, "connection has not been created: " << session_id);
        return;
    }

    curr_conn_id = m_session_map[session_id].conn_id;

    m_session_map.erase(session_id);

    lock.unlock();

    m_MB->disconnection_handle(curr_conn_id, session_id);
}

int32_t RpcServerTransportManager::create_threadpool(uint32_t threadpool_size) {
    try {
        m_pool = new RpcServerThreadPool(threadpool_size);
    } catch (...) {  // LCOV_EXCL_START
        return ReturnMessage::INITIALIZE_ERROR;
    }  // LCOV_EXCL_STOP

    m_pool->run();

    return ReturnMessage::OK;
}

void RpcServerTransportManager::destroy_threadpool() {
    if (m_pool != nullptr) {
        delete m_pool;
    }
}

int32_t RpcServerTransportManager::set_TCPTransport(const std::string& ip_address, uint32_t threadpool_size) {
    int32_t ret = 0;

    if (m_tcp_transport != nullptr) {
        RpcLogInfo(RPC_SERVER, "tcp transport exists: " << m_tcp_transport->ip_address());
        if (ip_address != m_tcp_transport->ip_address()) {
            RpcLogError(RPC_SERVER, ReturnMessage::ILLEGAL_OPERATION, "can not bind with " << ip_address);
            return ReturnMessage::ILLEGAL_OPERATION;
        } else {
            return ReturnMessage::OK;
        }
    }

    try {
        m_tcp_transport = new transport::TCPServerTransport(this, ip_address, threadpool_size);
    } catch (...) {  // LCOV_EXCL_START
        RpcLogError(RPC_SERVER, ReturnMessage::INITIALIZE_ERROR, "create tcp transport fail: " << ip_address);
        return ReturnMessage::INITIALIZE_ERROR;
    }  // LCOV_EXCL_STOP

    ret = m_tcp_transport->run();
    if (ret != ReturnMessage::OK) {  // LCOV_EXCL_START
        delete m_tcp_transport;
        m_tcp_transport = nullptr;
        RpcLogError(RPC_SERVER, ret, "run tcp transport fail: " << ip_address);
        return ret;
    }  // LCOV_EXCL_STOP

    RpcLogInfo(RPC_SERVER, "server manage block set tcp transport success: " << ip_address);

    return ReturnMessage::OK;
}

int32_t RpcServerTransportManager::set_LocalTransport(const std::string& path, uint32_t threadpool_size) {
    int32_t ret = 0;

    if (m_local_transport != nullptr) {
        RpcLogInfo(RPC_SERVER, "local transport exists: " << m_local_transport->path());
        if (path != m_local_transport->path()) {
            RpcLogError(RPC_SERVER, ReturnMessage::ILLEGAL_OPERATION, "can not bind with " << path);
            return ReturnMessage::ILLEGAL_OPERATION;
        } else {
            return ReturnMessage::OK;
        }
    }

    try {
        m_local_transport = new transport::LocalServerTransport(this, path, threadpool_size);
    } catch (...) {  // LCOV_EXCL_START
        RpcLogError(RPC_SERVER, ReturnMessage::INITIALIZE_ERROR, "create local transport fail: " << path);
        return ReturnMessage::INITIALIZE_ERROR;
    }  // LCOV_EXCL_STOP

    ret = m_local_transport->run();
    if (ret != ReturnMessage::OK) {  // LCOV_EXCL_START
        delete m_local_transport;
        m_local_transport = nullptr;
        RpcLogError(RPC_SERVER, ret, "run local transport fail: " << path);
        return ret;
    }  // LCOV_EXCL_STOP

    RpcLogInfo(RPC_SERVER, "server manage block set local transport success: " << path);

    return ReturnMessage::OK;
}

int32_t RpcServerTransportManager::set_UTCPTransport(const std::string& ip_address) {
    int32_t ret = 0;

    if (m_utcp_transport != nullptr) {
        RpcLogInfo(RPC_SERVER, "tcp transport exists: " << m_utcp_transport->ip_address());
        if (ip_address != m_utcp_transport->ip_address()) {
            RpcLogError(RPC_SERVER, ReturnMessage::ILLEGAL_OPERATION, "can not bind with " << ip_address);
            return ReturnMessage::ILLEGAL_OPERATION;
        } else {
            return ReturnMessage::OK;
        }
    }

    try {
        m_utcp_transport = new transport::UTCPServerTransport(this, ip_address);
    } catch (...) {  // LCOV_EXCL_START
        RpcLogError(RPC_SERVER, ReturnMessage::INITIALIZE_ERROR, "create tcp transport fail: " << ip_address);
        return ReturnMessage::INITIALIZE_ERROR;
    }  // LCOV_EXCL_STOP

    ret = m_utcp_transport->run();
    if (ret != ReturnMessage::OK) {  // LCOV_EXCL_START
        delete m_utcp_transport;
        m_utcp_transport = nullptr;
        RpcLogError(RPC_SERVER, ret, "run tcp transport fail: " << ip_address);
        return ret;
    }  // LCOV_EXCL_STOP

    RpcLogInfo(RPC_SERVER, "server manage block set tcp transport success: " << ip_address);

    return ReturnMessage::OK;
}

int32_t RpcServerTransportManager::set_UDSTransport(const std::string& path) {
#if !defined(_WIN32)
    int32_t ret = 0;

    if (m_uds_transport != nullptr) {
        RpcLogInfo(RPC_SERVER, "uds transport exists: " << m_uds_transport->path());
        if (path != m_uds_transport->path()) {
            RpcLogError(RPC_SERVER, ReturnMessage::ILLEGAL_OPERATION, "can not bind with " << path);
            return ReturnMessage::ILLEGAL_OPERATION;
        } else {
            return ReturnMessage::OK;
        }
    }

    try {
        m_uds_transport = new transport::UDSServerTransport(this, path);
    } catch (...) {  // LCOV_EXCL_START
        RpcLogError(RPC_SERVER, ReturnMessage::INITIALIZE_ERROR, "create uds transport fail: " << path);
        return ReturnMessage::INITIALIZE_ERROR;
    }  // LCOV_EXCL_STOP

    ret = m_uds_transport->run();
    if (ret != ReturnMessage::OK) {  // LCOV_EXCL_START
        delete m_uds_transport;
        m_uds_transport = nullptr;
        RpcLogError(RPC_SERVER, ret, "run uds transport fail: " << path);
        return ret;
    }  // LCOV_EXCL_STOP

    RpcLogInfo(RPC_SERVER, "server manage block set uds transport success: " << path);

    return ReturnMessage::OK;
#else
    RpcLogError(RPC_SERVER, ReturnMessage::TRANSPORT_ERROR, "UDS transport is not supported on Windows");
    return ReturnMessage::TRANSPORT_ERROR;
#endif
}

int32_t RpcServerTransportManager::set_RTPSTransport(const std::string& name) {
    int32_t ret = 0;

    if (m_rtps_transport != nullptr) {
        RpcLogInfo(RPC_SERVER, "local transport exists: " << m_rtps_transport->name());
        if (name != m_rtps_transport->name()) {
            RpcLogError(RPC_SERVER, ReturnMessage::ILLEGAL_OPERATION, "can not bind with " << name);
            return ReturnMessage::ILLEGAL_OPERATION;
        } else {
            return ReturnMessage::OK;
        }
    }

    try {
        m_rtps_transport = new transport::RTPSServerTransport(this, name);
    } catch (...) {  // LCOV_EXCL_START
        RpcLogError(RPC_SERVER, ReturnMessage::INITIALIZE_ERROR, "create rtps transport fail: " << name);
        return ReturnMessage::INITIALIZE_ERROR;
    }  // LCOV_EXCL_STOP

    ret = m_rtps_transport->run();
    if (ret != ReturnMessage::OK) {  // LCOV_EXCL_START
        delete m_rtps_transport;
        m_rtps_transport = nullptr;
        return ret;
    }  // LCOV_EXCL_STOP

    RpcLogInfo(RPC_SERVER, "server manage block set rtps transport success: " << name);

    return ReturnMessage::OK;
}

void RpcServerTransportManager::remove_AllTransport() {
    if (m_tcp_transport != nullptr) {
        m_tcp_transport->stop();
        delete m_tcp_transport;
        m_tcp_transport = nullptr;
    }
    if (m_local_transport != nullptr) {
        m_local_transport->stop();
        delete m_local_transport;
        m_local_transport = nullptr;
    }
    if (m_utcp_transport != nullptr) {
        m_utcp_transport->stop();
        delete m_utcp_transport;
        m_utcp_transport = nullptr;
    }
#if !defined(_WIN32)
    if (m_uds_transport != nullptr) {
        m_uds_transport->stop();
        delete m_uds_transport;
        m_uds_transport = nullptr;
    }
#endif
    if (m_rtps_transport != nullptr) {
        m_rtps_transport->stop();
        delete m_rtps_transport;
        m_rtps_transport = nullptr;
    }
}

uint32_t RpcServerTransportManager::get_transport_type() {
    return m_trans_type;
}

std::string RpcServerTransportManager::get_service_name() {
    return m_MB->service_name;
}

std::string RpcServerTransportManager::get_ip_address() {
    if (m_trans_type & TransportType::TCP) {
        return m_tcp_transport->ip_address();
    } else if (m_trans_type & TransportType::UTCP) {
        return m_utcp_transport->ip_address();
    } else {
        return "";
    }
}

}  // namespace server
}  // namespace rpc
}  // namespace vbs
