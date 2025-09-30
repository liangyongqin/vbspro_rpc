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
#include <transports/TCPProxyTransport.h>
#include <client/ProxyMB.h>
#include <time.h>
#include <sys/time.h>
#include <asio.hpp>
#include <fstream>
#include <iostream>
#include <cstring>
#include <mutex>
#include <condition_variable>
#include <chrono>
#include <utils/RpcLog.h>
#include <utils/RpcReturnCode.hpp>
#include "../strategies/ThreadPoolStrategy.h"
#include "transports/ProxyTransport.h"

using namespace std;

namespace vbs {
namespace rpc {
namespace transport {
class TCPProxyTransportHandler {
 public:
    TCPProxyTransportHandler() : io_service_(NULL), socket_(NULL), resolver_(NULL) {

        io_service_ = new asio::io_service();
        socket_ = new asio::ip::tcp::socket(*io_service_);
        resolver_ = new asio::ip::tcp::resolver(*io_service_);
    }

    TCPProxyTransportHandler(asio::io_context& io_context) : io_service_(NULL), socket_(NULL), resolver_(NULL) {

        io_service_ = new asio::io_service();
        socket_ = new asio::ip::tcp::socket(io_context);
        resolver_ = new asio::ip::tcp::resolver(io_context);
    }

    ~TCPProxyTransportHandler() {
        if (resolver_ != NULL) {
            delete resolver_;
        }
        if (socket_ != NULL) {
            delete socket_;
        }
        if (io_service_) {
            delete io_service_;
        }
    }

    asio::io_service* io_service_;
    asio::ip::tcp::socket* socket_;
    asio::ip::tcp::resolver* resolver_;
    asio::ip::tcp::resolver::iterator endpoint_iterator_;
};

class UNIXProxyTransportHandler {
 public:
    UNIXProxyTransportHandler() : io_service_(NULL), socket_(NULL), unix_endpoint(NULL) {
        io_service_ = new asio::io_service();
        socket_ = new asio::local::stream_protocol::socket(*io_service_);
    }

    ~UNIXProxyTransportHandler() {
        if (unix_endpoint != NULL) {
            delete unix_endpoint;
        }
        if (socket_ != NULL) {
            delete socket_;
        }
        if (io_service_) {
            delete io_service_;
        }
    }

    asio::io_service* io_service_;
    asio::local::stream_protocol::socket* socket_;
    asio::local::stream_protocol::endpoint* unix_endpoint;
};

}  // namespace transport
}  // namespace rpc
}  // namespace vbs

vbs::rpc::transport::TCPProxyTransport::TCPProxyTransport(const char* const& serverAddress)
    : m_handlerInfo(NULL), m_unixhandlerInfo(NULL), transportType(TransportType::TCP) {
    if (serverAddress[0] == '/') {
        m_unixhandlerInfo = new vbs::rpc::transport::UNIXProxyTransportHandler();
        m_unixhandlerInfo->unix_endpoint = new asio::local::stream_protocol::endpoint(serverAddress);

        serverAddress_ = serverAddress;
        connect_flag = 0;
        delete_flag = false;
        close_flag = false;
        transportType = TransportType::LOCAL;
    } else {
        std::string host = "127.0.0.1";
        std::string port = "80";
        if (strlen(serverAddress) > static_cast<size_t>(0)) {
            const std::string serverAddress_s(serverAddress);
            const size_t index = static_cast<size_t>(serverAddress_s.find(':', 1U));
            host = serverAddress_s.substr(0U, index);
            if (index != std::string::npos) {
                port = serverAddress_s.substr(index + 1U, serverAddress_s.size());
            }
        }
        m_handlerInfo = new vbs::rpc::transport::TCPProxyTransportHandler(
            *reinterpret_cast<asio::io_context*>(m_taskqueue->get_io_context()));
        const asio::ip::tcp::resolver::query query(asio::ip::tcp::v4(), host, port);
        m_handlerInfo->endpoint_iterator_ = m_handlerInfo->resolver_->resolve(query);
        m_server_ip = host + ':' + port;
        serverAddress_ = std::move(host);
        connect_flag = 0;
        delete_flag = false;
        close_flag = false;
        transportType = TransportType::TCP;
    }
}

vbs::rpc::transport::TCPProxyTransport::~TCPProxyTransport() {
    if (m_handlerInfo != NULL) {
        if (m_handlerInfo->socket_->is_open()) {
            try {  // LCOV_EXCL_START
                m_handlerInfo->socket_->close();
            } catch (const std::system_error& ex) {
                RpcLogError(RPC_CLIENT, vbs::rpc::ReturnMessage::CATCH_EXCEPTION,
                            "Caught std::system_error: " << ex.what());
            }  // LCOV_EXCL_STOP
        }

        delete m_handlerInfo;
    }
    if (m_unixhandlerInfo != NULL) {
        if (m_unixhandlerInfo->socket_->is_open()) {
            try {  // LCOV_EXCL_START
                m_unixhandlerInfo->socket_->close();
            } catch (const std::system_error& ex) {
                RpcLogError(RPC_CLIENT, vbs::rpc::ReturnMessage::CATCH_EXCEPTION,
                            "Caught std::system_error: " << ex.what());
            }  // LCOV_EXCL_STOP
        }

        delete m_unixhandlerInfo;
    }

    m_proxyMB->clearClassRegistry();
}

bool vbs::rpc::transport::TCPProxyTransport::initconnect() {
    run_task_queue();
    connect_fail();
    if (TransportType::TCP == transportType) {
        if (!m_handlerInfo->socket_->is_open()) {
            const asio::ip::tcp::resolver::iterator end_;

            if (m_handlerInfo->endpoint_iterator_ != end_) {

                std::mutex mutexWait;              // 互斥锁
                std::condition_variable condWait;  // 条件变量

                // 异步连接
                std::unique_lock<std::mutex> lockWait(mutexWait);
                m_handlerInfo->socket_->async_connect(
                    *m_handlerInfo->endpoint_iterator_, [&mutexWait, &condWait, this](const std::error_code& ec) {
                        if (!ec) {
                            connect_success();
                            condWait.notify_one();
                            RpcLogInfo(RPC_CLIENT,
                                       "proxy manage block init connect success, server_ip: " << m_server_ip);
                            return;
                        }
                        if (ec == asio::error::operation_aborted) {
                            RpcLogWarning(RPC_CLIENT, "proxy manage block init connect error: server not response, "
                                                          << ec.message());
                        } else if (ec == asio::error::connection_refused) {
                            RpcLogWarning(RPC_CLIENT, "proxy manage block init connect error: connection refused");
                            condWait.notify_one();
                        } else {
                            RpcLogWarning(RPC_CLIENT, "proxy manage block init connect error: " << ec.message());
                        }
                    });

                std::cv_status cvsts;
                cvsts = condWait.wait_for(lockWait, std::chrono::milliseconds(500));  // 500ms超时

                if (cvsts == std::cv_status::timeout) {
                    if (connect_flag == 0) {
                        m_handlerInfo->socket_->cancel();
                        return false;
                    }
                }

                // 等待连接完成
                m_handlerInfo->socket_->set_option(asio::ip::tcp::no_delay(true));
                m_handlerInfo->socket_->set_option(asio::socket_base::keep_alive(true));
                if (!connect_flag) {
                    return false;
                }
            }
        }
    } else if (TransportType::LOCAL == transportType) {
        if (!m_unixhandlerInfo->socket_->is_open()) {
            std::error_code error = asio::error::host_not_found;

            if (m_unixhandlerInfo->unix_endpoint != NULL) {
                (void)m_unixhandlerInfo->socket_->connect(*m_unixhandlerInfo->unix_endpoint, error);
            }

            if (error) {
                return false;
            }

            connect_success();
        }
    }
    return true;
}

bool vbs::rpc::transport::TCPProxyTransport::connect() {
    if (TransportType::TCP == transportType) {
        if (this->connect_flag == 0) {
            std::error_code error = asio::error::host_not_found;
            const asio::ip::tcp::resolver::iterator end_;

            if (m_handlerInfo->endpoint_iterator_ != end_) {
                (void)m_handlerInfo->socket_->connect(*m_handlerInfo->endpoint_iterator_, error);
            }

            if (error) {
                return false;
            }

            m_handlerInfo->socket_->set_option(asio::ip::tcp::no_delay(true));
            m_handlerInfo->socket_->set_option(asio::socket_base::keep_alive(true));
            // asio::socket_base::linger option(true, 0);
            // m_handlerInfo->socket_->set_option(option);
            connect_success();
        }
    } else if (TransportType::LOCAL == transportType) {
        if (this->connect_flag == 0) {
            std::error_code error = asio::error::host_not_found;

            if (m_unixhandlerInfo->unix_endpoint != NULL) {
                (void)m_unixhandlerInfo->socket_->connect(*m_unixhandlerInfo->unix_endpoint, error);
            }

            if (error) {
                return false;
            }
        }

        connect_success();
    }

    RpcLogInfo(RPC_CLIENT, "proxy manage block connect success: " << m_server_ip);

    return true;
}

bool vbs::rpc::transport::TCPProxyTransport::send(const void* const buffer, const size_t bufferSize) {

    const char* const buff = static_cast<const char*>(buffer);

    if (buff != NULL) {
        std::error_code error = std::error_code();
        size_t bytes_sent = static_cast<size_t>(0);
        if (TransportType::TCP == transportType) {
            bytes_sent =
                asio::write(*m_handlerInfo->socket_, asio::buffer(buff, bufferSize), asio::transfer_all(), error);
        } else if (TransportType::LOCAL == transportType) {
            bytes_sent =
                asio::write(*m_unixhandlerInfo->socket_, asio::buffer(buff, bufferSize), asio::transfer_all(), error);
        }
        if (bytes_sent != static_cast<size_t>(0)) {
            return true;
        } else
            RpcLogWarning(RPC_CLIENT, "tcp transport send data fail, error: " << error.message());  // LCOV_EXCL_LINE

    } else {
        RpcLogWarning(RPC_CLIENT, "data is null");  // LCOV_EXCL_LINE
    }

    return false;
}

// dataToRead == 0 -> es bloqueante
// 0 OK
// 1 Connection close
// -1 ERROR
int32_t vbs::rpc::transport::TCPProxyTransport::receive(void* buffer, const size_t bufferSize, size_t& dataToRead) {
    if ((buffer != NULL) && (bufferSize > static_cast<size_t>(0))) {
        std::error_code ec = std::error_code();

        // Check the space in the buffer.
        if (bufferSize < dataToRead) {
            dataToRead = static_cast<size_t>(0);  // LCOV_EXCL_START
            return -1;                            // LCOV_EXCL_STOP
        }

        if (TransportType::TCP == transportType) {
            dataToRead =
                asio::read(*m_handlerInfo->socket_, asio::buffer(buffer, bufferSize), asio::transfer_all(), ec);
        } else if (TransportType::LOCAL == transportType) {
            dataToRead =
                asio::read(*m_unixhandlerInfo->socket_, asio::buffer(buffer, bufferSize), asio::transfer_all(), ec);
        }

        if ((ec != asio::error::eof) && (ec != asio::error::connection_reset)) {
            return 0;
        } else {
            connect_fail();
            return 1;
        }
    }

    return -1;
}

void vbs::rpc::transport::TCPProxyTransport::close_sockfd() {
    recv_lock.lock();
    if (TransportType::TCP == transportType) {
        if (m_handlerInfo->socket_ == nullptr || !m_handlerInfo->socket_->is_open()) {
            recv_lock.unlock();
            return;
        }
    } else if (TransportType::LOCAL == transportType) {
        if (m_unixhandlerInfo->socket_ == nullptr || !m_unixhandlerInfo->socket_->is_open()) {
            recv_lock.unlock();
            return;
        }
    }

    try {
        if (TransportType::TCP == transportType) {
            m_handlerInfo->socket_->close();
        } else if (TransportType::LOCAL == transportType) {
            m_unixhandlerInfo->socket_->close();
        }
    } catch (const std::system_error& e) {  // LCOV_EXCL_START
        RpcLogError(RPC_CLIENT, vbs::rpc::ReturnMessage::CATCH_EXCEPTION,
                    "Failed to close socket: " << e.what());  // LCOV_EXCL_STOP
    }
    recv_lock.unlock();
}

void vbs::rpc::transport::TCPProxyTransport::shutdown() {
    socket_lock.lock();
    RpcLogDebug(RPC_CLIENT, "proxy shutdown");
    int32_t shutdown_count = 0;
    while (1) {
        try {
            if (TransportType::TCP == transportType) {
                m_handlerInfo->socket_->shutdown(asio::ip::tcp::socket::shutdown_both);
            } else if (TransportType::LOCAL == transportType) {
                m_unixhandlerInfo->socket_->shutdown(asio::local::stream_protocol::socket::shutdown_both);
            }
            break;
        } catch (const std::system_error& e) {                                   // LCOV_EXCL_START
            RpcLogDebug(RPC_CLIENT, "Failed to shutdown socket: " << e.what());  // LCOV_EXCL_STOP
            if (e.code() != std::make_error_code(std::errc::device_or_resource_busy)) {
                break;
            } else {
                if (shutdown_count >= 100) {
                    break;
                }
                shutdown_count++;
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    socket_lock.unlock();
}

bool vbs::rpc::transport::TCPProxyTransport::reconnect() {
    if (TransportType::TCP == transportType) {
        socket_lock.lock();
        if (delete_flag == true) {
            socket_lock.unlock();
            return false;
        }
        close_sockfd();
        close_flag = true;
        clean_async();
        clean_sync();
        if (m_handlerInfo->socket_ != NULL) {
            delete m_handlerInfo->socket_;
            m_handlerInfo->socket_ = nullptr;
        }
        m_handlerInfo->socket_ = new asio::ip::tcp::socket(*m_handlerInfo->io_service_);
        socket_lock.unlock();

        if (m_handlerInfo->resolver_ != NULL) {
            delete m_handlerInfo->resolver_;
        }
        m_handlerInfo->resolver_ = new asio::ip::tcp::resolver(*m_handlerInfo->io_service_);
    } else if (TransportType::LOCAL == transportType) {
        socket_lock.lock();
        if (delete_flag == true) {
            socket_lock.unlock();
            return false;
        }
        close_sockfd();
        close_flag = true;
        clean_async();
        clean_sync();
        if (m_unixhandlerInfo->socket_ != NULL) {
            delete m_unixhandlerInfo->socket_;
            m_unixhandlerInfo->socket_ = nullptr;
        }
        m_unixhandlerInfo->socket_ = new asio::local::stream_protocol::socket(*m_unixhandlerInfo->io_service_);
        socket_lock.unlock();

        if (m_unixhandlerInfo->unix_endpoint != NULL) {
            delete m_unixhandlerInfo->unix_endpoint;
        }
        m_unixhandlerInfo->unix_endpoint = new asio::local::stream_protocol::endpoint(serverAddress_);
    }

    // 重置退避状态
    resetBackoffState();

    while (1) {
        m_reconnectCount++;

        // 计算当前应该等待的退避间隔
        try {
            auto backoff_interval = calculateBackoffInterval();
            RpcLogDebug(RPC_PROXY,
                        "Reconnect attempt " << m_reconnectCount << ", waiting " << backoff_interval.count() << "ms");
            std::this_thread::sleep_for(backoff_interval);
        } catch (const std::exception& e) {
            RpcLogWarning(RPC_PROXY, "Backoff interval calculation failed: " << e.what());
            std::this_thread::sleep_for(INITIAL_INTERVAL);
        }

        socket_lock.lock();
        recv_lock.lock();
        if (delete_flag == true) {
            recv_lock.unlock();
            socket_lock.unlock();
            return false;
        }
        if (connect()) {
            close_flag = false;
            recv_lock.unlock();
            socket_lock.unlock();
            RpcLogDebug(RPC_PROXY, "Reconnect successful after " << m_reconnectCount << " attempts");
            break;
        }
        recv_lock.unlock();
        socket_lock.unlock();
    }

    return true;
}

void vbs::rpc::transport::TCPProxyTransport::handle_recv() {
    size_t responseBufferUse = MSG_HEADER_SIZE;
    int retCode = -1;
    char msg_tail_buffer[MSG_TAILER_SIZE] = {0};

    if (connect_flag != 1) {
        // 重置退避状态
        resetBackoffState();

        while (1) {
            m_reconnectCount++;

            // 计算当前应该等待的退避间隔
            try {
                auto backoff_interval = calculateBackoffInterval();
                RpcLogDebug(RPC_PROXY, "Reconnect attempt " << m_reconnectCount << ", waiting "
                                                            << backoff_interval.count() << "ms");
                std::this_thread::sleep_for(backoff_interval);
            } catch (const std::exception& e) {
                RpcLogWarning(RPC_PROXY, "Backoff interval calculation failed: " << e.what());
                std::this_thread::sleep_for(INITIAL_INTERVAL);
            }

            recv_lock.lock();
            if (delete_flag == true) {
                recv_lock.unlock();
                return;
            }
            if (connect()) {
                recv_lock.unlock();
                RpcLogDebug(RPC_PROXY, "handle_recv: Reconnect successful after " << m_reconnectCount << " attempts");
                break;
            }
            recv_lock.unlock();
        }
    }

    while (1) {
        responseBufferUse = MSG_HEADER_SIZE;
        char responsebuf[64];
        recv_lock.lock();
        RpcLogDebug(RPC_CLIENT, "[Line:" << __LINE__ << "] handle_recv: msg head recv start");
        retCode = receive((void*)&responsebuf, MSG_HEADER_SIZE, responseBufferUse);
        RpcLogDebug(RPC_CLIENT, "[Line:" << __LINE__ << "] handle_recv: msg head recv end");
        vbsutil::ecdr::FastBuffer cdrBuffer(responsebuf, responseBufferUse);
        vbsutil::ecdr::Cdr dcdr(cdrBuffer);

        RpcLogDebug(RPC_CLIENT, "[Line:" << __LINE__ << "] handle_recv: magic " << std::showbase << std::hex
                                         << msg_head.magic_num << "; msgcode " << msg_head.msg_type << "; seq "
                                         << msg_head.sn << "; length " << msg_head.body_len);
        if (retCode == 0 && responseBufferUse >= 32) {
            heartbeat_flag = 0;
            try {
                msg_head.deserialize(dcdr);
            } catch (const std::exception& ex) {  // LCOV_EXCL_START
                RpcLogError(RPC_CLIENT, vbs::rpc::ReturnMessage::CATCH_EXCEPTION,
                            "handle recv deserialize msg head caught exception: " << ex.what());  // LCOV_EXCL_STOP
            }

            RpcLogInfo(RPC_CLIENT, "client recv response, server_ip: " << m_server_ip << ", msg_type: "
                                                                       << msg_head.msg_type << ", sn: " << msg_head.sn);

            if (msg_head.magic_num == RPCHEAD_MAGICNUM) {
                if ((msg_head.msg_type == RPC_MSG_NORM_RES) || (msg_head.msg_type == RPC_MSG_EVENT_ACK)) {
                    RpcLogDebug(RPC_CLIENT, "[Line:" << __LINE__ << "] handle_recv: useflag " << std::showbase
                                                     << std::hex << static_cast<int32_t>(Sync_OverTime_Stat.useflag)
                                                     << " msgseq " << msg_head.sn << " overtimeseq "
                                                     << Sync_OverTime_Stat.seqnum);
                    std::unique_lock<std::mutex> lockWait(Sync_OverTime_Stat.mutexWait);
                    if ((WaitFlag::INUSE == Sync_OverTime_Stat.useflag) &&
                        (msg_head.sn == (uint32_t)Sync_OverTime_Stat.seqnum)) {
                        Sync_OverTime_Stat.recv_pkt = true;
                        Sync_OverTime_Stat.condWait.notify_one();
                        lockWait.unlock();
                    } else {
                        lockWait.unlock();
                        void* buffer = malloc(msg_head.body_len);
                        responseBufferUse = msg_head.body_len;
                        retCode = receive(buffer, msg_head.body_len, responseBufferUse);
                        if (retCode < 0) {
                            RpcLogWarning(RPC_CLIENT, "handle recv err: receive return fail");  // LCOV_EXCL_LINE
                        }
                        recv_lock.unlock();

                        Client_Stat_Record.rep_fail_num++;
                        RpcLogInfo(RPC_CLIENT, "client recv a response which is already timeout");
                        free(buffer);
                    }
                } else if ((msg_head.msg_type == RPC_MSG_STREAM_RES) || (msg_head.msg_type == RPC_MSG_STREAM_STOP)) {
                    // execute task immediately
                    auto ret = get_task_queue()->executeTaskImmediately(msg_head.sn, vbs::rpc::ReturnMessage::OK);
                    if (ret == false) {
                        void* buffer = malloc(msg_head.body_len);  // LCOV_EXCL_START
                        responseBufferUse = msg_head.body_len;
                        retCode = receive(buffer, msg_head.body_len, responseBufferUse);
                        if (retCode < 0) {
                            RpcLogWarning(RPC_CLIENT, "handle recv err: receive return fail");
                        }
                        recv_lock.unlock();

                        Client_Stat_Record.rep_fail_num++;
                        RpcLogInfo(RPC_CLIENT, "client recv a response which is already timeout");
                        free(buffer);  // LCOV_EXCL_STOP
                    }
                } else if (msg_head.msg_type == RPC_MSG_FAIL) {
                    std::unique_lock<std::mutex> lockWaitsync(Sync_OverTime_Stat.mutexWait);
                    if ((WaitFlag::INUSE == Sync_OverTime_Stat.useflag) &&
                        (msg_head.sn == (uint32_t)Sync_OverTime_Stat.seqnum)) {
                        Sync_OverTime_Stat.recv_pkt = true;
                        Sync_OverTime_Stat.condWait.notify_one();
                        lockWaitsync.unlock();
                    } else {
                        auto ret = m_taskqueue->executeTaskImmediately(msg_head.sn, RPC_MSG_FAIL);
                        lockWaitsync.unlock();
                        if (ret == false) {
                            void* buffer = malloc(msg_head.body_len);  // LCOV_EXCL_START
                            responseBufferUse = msg_head.body_len;
                            retCode = receive(buffer, msg_head.body_len, responseBufferUse);
                            if (retCode < 0) {
                                RpcLogWarning(RPC_CLIENT, "handle recv err: receive return fail");
                            }
                            recv_lock.unlock();

                            Client_Stat_Record.rep_fail_num++;
                            RpcLogInfo(RPC_CLIENT, "client recv a response which is already timeout");
                            free(buffer);  // LCOV_EXCL_STOP
                        }
                    }
                } else if (msg_head.msg_type == RPC_MSG_EVENT) {
                    int32_t usr_ret = vbs::rpc::ReturnMessage::OK;
                    size_t eventBufferUse = 0;
                    char* responsebuf = (char*)calloc(msg_head.body_len, sizeof(char));
                    int retCode = receive(responsebuf, msg_head.body_len, eventBufferUse);
                    recv_lock.unlock();

                    if (retCode >= 0) {
                        if (eventBufferUse > 0) {
                            vbsutil::ecdr::FastBuffer cdrBuffer(responsebuf, eventBufferUse);
                            vbsutil::ecdr::Cdr dcdr(cdrBuffer);

                            std::string interface_name_r, operation_name_r;
                            try {
                                dcdr.deserialize(interface_name_r);
                                dcdr.deserialize(operation_name_r);
                            } catch (const std::exception& ex) {  // LCOV_EXCL_START
                                RpcLogError(RPC_CLIENT, vbs::rpc::ReturnMessage::CATCH_EXCEPTION,
                                            "handle recv get interface&operation name caught exception: "
                                                << ex.what());  // LCOV_EXCL_STOP
                            }

                            std::string class_name = interface_name_r + operation_name_r;
                            auto response_class = m_proxyMB->createInstance(class_name);
                            if (response_class != nullptr) {
                                response_class->deserialize(dcdr);
                            }
                            auto func = getEventCallback(class_name);
                            try {
                                if (func != nullptr) {
                                    func(usr_ret, response_class);
                                }
                            } catch (...) {
                                RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION,
                                            "catch exception from user callback");
                            }
                            delete response_class;
                        }
                    } else {
                        RpcLogWarning(RPC_CLIENT,
                                      "ERROR: event receive err because receive func return "  // LCOV_EXCL_START
                                          << std::to_string(retCode));                         // LCOV_EXCL_STOP
                    }

                    free(responsebuf);
                }
                // heartbeat
                else if (msg_head.msg_type == RPC_MSG_HEARTBEAT) {
                    size_t heartbeatBufferUse = 0;
                    if (msg_head.body_len == MSG_TAILER_SIZE) {
                        retCode = receive(msg_tail_buffer, msg_head.body_len, heartbeatBufferUse);
                        if (retCode < 0) {
                            RpcLogWarning(RPC_CLIENT, "handle recv err: receive return fail");  // LCOV_EXCL_LINE
                        }
                        recv_lock.unlock();
                        Client_Stat_Record.rep_success_num++;
                        RpcLogDebug(RPC_CLIENT, "handle recv: receive heartbeat msg msg_type: "
                                                    << msg_head.msg_type << "heartbeat_flag is: " << heartbeat_flag);
                    } else {
                        void* buffer = malloc(msg_head.body_len);  // LCOV_EXCL_START
                        retCode = receive(buffer, msg_head.body_len, heartbeatBufferUse);
                        if (retCode < 0) {
                            RpcLogWarning(RPC_CLIENT, "handle recv err: receive return fail");
                        }
                        recv_lock.unlock();
                        Client_Stat_Record.rep_fail_num++;
                        RpcLogWarning(RPC_CLIENT, "handle recv err: err receive heartbeat msg msg_size is: "
                                                      << msg_head.body_len << "heartbeat_flag is: " << heartbeat_flag);
                        free(buffer);  // LCOV_EXCL_STOP
                    }
                } else {
                    void* buffer = malloc(msg_head.body_len);  // LCOV_EXCL_START
                    responseBufferUse = msg_head.body_len;
                    retCode = receive(buffer, msg_head.body_len, responseBufferUse);
                    if (retCode < 0) {
                        RpcLogWarning(RPC_CLIENT, "handle recv err: receive return fail");
                    }
                    recv_lock.unlock();

                    Client_Stat_Record.rep_fail_num++;
                    RpcLogWarning(RPC_CLIENT, "handle recv err: err reply msg msg_type: " << msg_head.msg_type);
                    free(buffer);  // LCOV_EXCL_STOP
                }

            } else {
                Client_Stat_Record.rep_fail_num++;  // LCOV_EXCL_START
                RpcLogWarning(RPC_CLIENT, "handle recv err: not received a cdr message");
                recv_lock.unlock();  // LCOV_EXCL_STOP
            }
        } else {
            if ((responseBufferUse == 0) || (retCode == 1)) {
                if (delete_flag == true) {
                    RpcLogInfo(RPC_CLIENT, "client close the connection, server_ip: " << m_server_ip);
                    connect_fail();
                    recv_lock.unlock();
                    break;
                } else {
                    RpcLogWarning(RPC_CLIENT, "connection close and try to reconnect, server_ip: " << m_server_ip);
                    recv_lock.unlock();
                    if (connect_flag != 1) {
                        m_proxyMB->NotifyAllClientException(vbs::rpc::ReturnMessage::SERVER_NOT_FOUND);
                        if (!reconnect()) {
                            RpcLogWarning(RPC_CLIENT, "client stop reconnecting, server_ip: " << m_server_ip);
                            return;
                        }
                    }
                }
            } else {
                Client_Stat_Record.rep_fail_num++;  // LCOV_EXCL_START
                RpcLogWarning(RPC_CLIENT, "Error receiving the cdr message");
                recv_lock.unlock();  // LCOV_EXCL_STOP
            }
        }
    }
}

int32_t vbs::rpc::transport::TCPProxyTransport::sync_send(const char* const interface_name,
                                                          const char* const operation_name,
                                                          const vbs::rpc::RpcMessageType* request,
                                                          vbs::rpc::RpcMessageType* response,
                                                          std::chrono::nanoseconds expire) {
    sync_thread_lock.lock();
    socket_lock.lock();
    {
        uint32_t seq;
        uint32_t length;
        try {
            scdr.reset();
            scdr.jump(32);
            RpcLogDebug(RPC_CLIENT, "interface is " << interface_name << " operation is " << operation_name);
            scdr.serialize(interface_name);
            scdr.serialize(operation_name);
            if (request != NULL) {
                request->serialize(scdr);
            }
            int32_t magic_tail = RPCTAIL_MAGICNUM;
            scdr << 0;          /* server func ret, not used in request */
            scdr << magic_tail; /* msg tail magic num */

            int32_t magic_num = RPCHEAD_MAGICNUM;
            int32_t msg_code = RPC_MSG_NORM_REQ;
            seq = Client_Stat_Record.req_num;
            Client_Stat_Record.req_num++;
            uint32_t msg_seq = seq;
            length = (uint32_t)scdr.getSerializedDataLength() - 32;

            scdr.reset();
            scdr << magic_num;
            scdr << msg_code;
            scdr << msg_seq;
            scdr << length;

            RpcLogInfo(RPC_CLIENT, "client send request, server_ip: "
                                       << m_server_ip << ", interface: " << interface_name << ", operation: "
                                       << operation_name << ", msg_type: " << msg_code << ", sn: " << msg_seq);

        } catch (std::exception& ex) {  // LCOV_EXCL_START
            RpcLogError(RPC_CLIENT, vbs::rpc::ReturnMessage::SERIALIZE_FAILED,
                        "sync send caught exception: " << ex.what());
            socket_lock.unlock();
            sync_thread_lock.unlock();
            return vbs::rpc::ReturnMessage::SERIALIZE_FAILED;  // LCOV_EXCL_STOP
        }

        char* buffer = serializeBuffer.getBuffer();

        if (connect_flag) {
            std::unique_lock<std::mutex> lockWait(Sync_OverTime_Stat.mutexWait);

            if (Sync_OverTime_Stat.useflag == WaitFlag::INUSE) {
                RpcLogWarning(RPC_CLIENT, "sync too many requests");
                socket_lock.unlock();
                sync_thread_lock.unlock();
                return vbs::rpc::ReturnMessage::OUT_OF_RESOURCES;
            }

            Sync_OverTime_Stat.useflag = WaitFlag::INUSE;
            Sync_OverTime_Stat.seqnum = seq;

            if (send(buffer, (length + 32))) {
                Client_Stat_Record.req_success_num++;
                socket_lock.unlock();
            } else {
                Sync_OverTime_Stat.useflag = WaitFlag::UNUSED;  // LCOV_EXCL_START
                Sync_OverTime_Stat.seqnum = 0;
                Client_Stat_Record.req_fail_num++;
                socket_lock.unlock();
                sync_thread_lock.unlock();
                return vbs::rpc::ReturnMessage::SEND_FAILED;  // LCOV_EXCL_STOP
            }

            std::cv_status cvsts;
            if ((expire != std::chrono::nanoseconds::max()) && (expire.count() != static_cast<int64_t>(-1))) {
                cvsts = Sync_OverTime_Stat.condWait.wait_for(lockWait, expire);
            } else {
                Sync_OverTime_Stat.condWait.wait(lockWait);
                cvsts = std::cv_status::no_timeout;
            }

            if ((cvsts == std::cv_status::timeout) && (Sync_OverTime_Stat.recv_pkt == false)) {
                Sync_OverTime_Stat.useflag = WaitFlag::UNUSED;
                Sync_OverTime_Stat.seqnum = 0;
                if (heartbeat_flag > m_proxyMB->m_heartbeat_threshold_count) {
                    RpcLogWarning(RPC_CLIENT, "remote server is not responding");
                    sync_thread_lock.unlock();
                    return vbs::rpc::ReturnMessage::SERVER_NOT_RESPONDING;
                } else {
                    RpcLogWarning(RPC_CLIENT, "client send request timeout, server_ip: "
                                                  << m_server_ip << ", interface: " << interface_name
                                                  << ", operation: " << operation_name);
                    sync_thread_lock.unlock();
                    return vbs::rpc::ReturnMessage::TIMEOUT;
                }
            } else if (Sync_OverTime_Stat.useflag == WaitFlag::INUSE) {
                int32_t code = msg_head.msg_type;
                int32_t usr_ret = vbs::rpc::ReturnMessage::UNKNOWN;
                size_t responseBufferUse = 0;
                char* responsebuf = (char*)calloc(msg_head.body_len, sizeof(char));
                int retCode = receive(responsebuf, msg_head.body_len, responseBufferUse);
                Sync_OverTime_Stat.recv_pkt = false;
                recv_lock.unlock();

                if (retCode >= 0) {
                    if (responseBufferUse > 0) {
                        vbsutil::ecdr::FastBuffer cdrBuffer(responsebuf, responseBufferUse);
                        vbsutil::ecdr::Cdr dcdr(cdrBuffer);

                        if (code == 1) {
                            std::string interface_name_r, operation_name_r;
                            try {
                                dcdr.deserialize(interface_name_r);
                                dcdr.deserialize(operation_name_r);
                            } catch (const std::exception& ex) {  // LCOV_EXCL_START
                                RpcLogError(RPC_CLIENT, vbs::rpc::ReturnMessage::CATCH_EXCEPTION,
                                            "sync send get interface&operation name caught exception: "
                                                << ex.what());  // LCOV_EXCL_STOP
                            }

                            // find dcdr class
                            if (interface_name_r.compare(interface_name) == 0 &&
                                operation_name_r.compare(operation_name) == 0) {
                                if (response != NULL) {
                                    response->deserialize(dcdr);
                                }
                                usr_ret = vbs::rpc::ReturnMessage::OK;
                                try {
                                    int32_t server_func_ret;
                                    uint32_t msg_tail;
                                    dcdr >> server_func_ret;
                                    dcdr >> msg_tail;
                                    usr_ret = server_func_ret;

                                    if (msg_tail != RPCTAIL_MAGICNUM) {
                                        RpcLogWarning(RPC_CLIENT,
                                                      "remote msg tail err tail is: "
                                                          << std::to_string(msg_tail) << " local msg tail is"
                                                          << std::to_string(RPCTAIL_MAGICNUM));  // LCOV_EXCL_LINE
                                    }
                                } catch (...) {  // LCOV_EXCL_START
                                    RpcLogInfo(RPC_CLIENT,
                                               "remote rpc server dose not support msg tail");  // LCOV_EXCL_STOP
                                }
                                Client_Stat_Record.rep_success_num++;
                            } else {
                                Client_Stat_Record.rep_fail_num++;  // LCOV_EXCL_START
                                RpcLogWarning(RPC_CLIENT, "ERROR: Bad reply, reply to other operation");
                                usr_ret = vbs::rpc::ReturnMessage::MESSAGE_ERROR;  // LCOV_EXCL_STOP
                            }
                        } else if (code == -1) {
                            Client_Stat_Record.rep_fail_num++;
                            int32_t err_return;
                            std::string errormsg;
                            try {
                                dcdr.deserialize(err_return);
                                dcdr.deserialize(errormsg);
                                RpcLogWarning(RPC_CLIENT,
                                              "server return : " << err_return << " err: " << errormsg.data());
                            } catch (const std::exception& ex) {  // LCOV_EXCL_START
                                RpcLogError(RPC_CLIENT, vbs::rpc::ReturnMessage::DESERIALIZE_FAILED,
                                            "sync send code -1 caught exception: " << ex.what());
                                err_return = vbs::rpc::ReturnMessage::DESERIALIZE_FAILED;  // LCOV_EXCL_STOP
                            }
                            usr_ret = err_return;
                        } else {
                            Client_Stat_Record.rep_fail_num++;  // LCOV_EXCL_START
                            RpcLogWarning(RPC_CLIENT, "ERROR: CDR message is not a reply or error message");
                            usr_ret = vbs::rpc::ReturnMessage::MESSAGE_ERROR;  // LCOV_EXCL_STOP
                        }
                    }
                } else {
                    RpcLogWarning(RPC_CLIENT, "ERROR: sync receive err because receive func return "  // LCOV_EXCL_START
                                                  << std::to_string(retCode));
                    usr_ret = vbs::rpc::ReturnMessage::CLIENT_INTERNAL_ERROR;  // LCOV_EXCL_STOP
                }
                Sync_OverTime_Stat.useflag = WaitFlag::UNUSED;
                Sync_OverTime_Stat.seqnum = 0;
                free(responsebuf);
                sync_thread_lock.unlock();
                return usr_ret;
            } else if (Sync_OverTime_Stat.useflag == WaitFlag::UNUSED) {
                //非超时，由于连接断开无法接收对应响应故不等待超时结果直接返回错误
                RpcLogWarning(RPC_CLIENT, "ERROR: sync response err because remote server not found: " << m_server_ip);
                sync_thread_lock.unlock();
                return vbs::rpc::ReturnMessage::SERVER_NOT_FOUND;
            }
        } else {
            Client_Stat_Record.req_fail_num++;
            scdr.reset();
            socket_lock.unlock();
            if (TransportType::TCP == transportType) {
                RpcLogWarning(RPC_CLIENT, "client send request fail because remote server not found: " << m_server_ip);
            } else if (TransportType::LOCAL == transportType) {
                std::ifstream file(serverAddress_);
                if (!file.good()) {
                    RpcLogWarning(
                        RPC_CLIENT,
                        "ERROR: sync send err because local server not found and file not exists: " << serverAddress_);
                } else {
                    RpcLogWarning(RPC_CLIENT,
                                  "ERROR: sync send err because local server not found but file already exists: "
                                      << serverAddress_);
                }
                file.close();
            }
            sync_thread_lock.unlock();
            return vbs::rpc::ReturnMessage::SERVER_NOT_FOUND;
        }
    }
    sync_thread_lock.unlock();
    return vbs::rpc::ReturnMessage::OK;
}

int32_t vbs::rpc::transport::TCPProxyTransport::async_send_handle(
    std::string interface_name, std::string operation_name,
    std::function<void(int32_t, vbs::rpc::RpcMessageType*)> func, std::chrono::nanoseconds expire, uint32_t seq,
    char* send_buffer, size_t send_size) {
    int32_t usr_ret = vbs::rpc::ReturnMessage::UNKNOWN;

    bool ret = get_task_queue()->addTask(interface_name, operation_name, seq, func, expire, this);
    if (!ret) {
        RpcLogWarning(RPC_CLIENT, "client fail to add async task, interface: " << interface_name << ", operation: "
                                                                               << operation_name << ", sn: " << seq);
        return vbs::rpc::ReturnMessage::NOT_ENABLED;
    }

    RpcLogDebug(RPC_CLIENT, "[Line:" << __LINE__ << "] async_send_handle: send buffer size " << std::showbase
                                     << std::hex << send_size << " seqnum " << seq);
    if (send(send_buffer, send_size)) {
        Client_Stat_Record.req_success_num++;
        socket_lock.unlock();
        return vbs::rpc::ReturnMessage::OK;
    } else {
        Client_Stat_Record.req_fail_num++;  // LCOV_EXCL_START
        socket_lock.unlock();
        return vbs::rpc::ReturnMessage::SEND_FAILED;  // LCOV_EXCL_STOP
    }

    return usr_ret;
}

int32_t vbs::rpc::transport::TCPProxyTransport::async_send(const char* interface_name, const char* operation_name,
                                                           const vbs::rpc::RpcMessageType* request,
                                                           std::function<void(int32_t, vbs::rpc::RpcMessageType*)> func,
                                                           std::chrono::nanoseconds expire) {
    socket_lock.lock();
    auto seq = Client_Stat_Record.async_num;

    Client_Stat_Record.req_num++;
    Client_Stat_Record.async_num = seq + 1;

    uint32_t length = 0;
    try {
        scdr.reset();
        scdr.jump(32);
        RpcLogDebug(RPC_CLIENT, "interface is " << interface_name << " operation is " << operation_name);
        scdr.serialize(interface_name);
        scdr.serialize(operation_name);
        if (request != NULL) {
            // scdr << request;
            request->serialize(scdr);
        }
        int32_t magic_tail = RPCTAIL_MAGICNUM;
        scdr << 0;          /* server func ret, not used in request */
        scdr << magic_tail; /* msg tail magic num */

        int32_t magic_num = RPCHEAD_MAGICNUM;
        int32_t msg_code = RPC_MSG_STREAM_REQ;

        uint32_t msg_seq = seq;
        length = (uint32_t)scdr.getSerializedDataLength() - 32;

        scdr.reset();
        scdr << magic_num;
        scdr << msg_code;
        scdr << msg_seq;
        scdr << length;

        RpcLogInfo(RPC_CLIENT, "client send request, server_ip: " << m_server_ip << ", interface: " << interface_name
                                                                  << ", operation: " << operation_name
                                                                  << ", msg_type: " << msg_code << ", sn: " << msg_seq);

    } catch (std::exception& ex) {  // LCOV_EXCL_START
        RpcLogError(RPC_CLIENT, vbs::rpc::ReturnMessage::SERIALIZE_FAILED,
                    "async send caught exception: " << ex.what());
        socket_lock.unlock();
        return vbs::rpc::ReturnMessage::SERIALIZE_FAILED;  // LCOV_EXCL_STOP
    }

    char* buffer = serializeBuffer.getBuffer();
    if (connect_flag) {
        try {
            auto ret = async_send_handle(interface_name, operation_name, func, expire, seq, buffer, length + 32);
            if (ret != vbs::rpc::ReturnMessage::OK) {
                return ret;
            }

        } catch (...) {
            socket_lock.unlock();
            RpcLogError(RPC_CLIENT, ReturnMessage::CATCH_EXCEPTION, "catch exception: async send");
            return ReturnMessage::CLIENT_INTERNAL_ERROR;
        }
    } else {
        Client_Stat_Record.req_fail_num++;
        scdr.reset();
        socket_lock.unlock();
        if (TransportType::TCP == transportType) {
            RpcLogWarning(RPC_CLIENT, "client send request fail because remote server not found: " << m_server_ip);
        } else if (TransportType::LOCAL == transportType) {
            std::ifstream file(serverAddress_);
            if (!file.good()) {
                RpcLogWarning(RPC_CLIENT, "ERROR: async send err because local server not found and file not exists: "
                                              << serverAddress_);
            } else {
                RpcLogWarning(
                    RPC_CLIENT,
                    "ERROR: async send err because local server not found but file already exists: " << serverAddress_);
            }
            file.close();
        }
        return vbs::rpc::ReturnMessage::SERVER_NOT_FOUND;
    }

    return vbs::rpc::ReturnMessage::OK;
}

int32_t vbs::rpc::transport::TCPProxyTransport::sync_send(const char* const interface_name,
                                                          const char* const operation_name,
                                                          const vbs::rpc::RpcMessageType* request,
                                                          vbs::rpc::RpcMessageType* response, int32_t expire) {
    std::chrono::nanoseconds nsDuration;
    if (expire != -1) {
        nsDuration = std::chrono::nanoseconds(static_cast<int64_t>(expire) * 1000 * 1000);
    } else {
        nsDuration = std::chrono::nanoseconds::max();
    }
    return sync_send(interface_name, operation_name, request, response, nsDuration);
}

int32_t vbs::rpc::transport::TCPProxyTransport::async_send(const char* interface_name, const char* operation_name,
                                                           const vbs::rpc::RpcMessageType* request,
                                                           std::function<void(int32_t, vbs::rpc::RpcMessageType*)> func,
                                                           int32_t expire) {
    std::chrono::nanoseconds nsDuration;
    if (expire != -1) {
        nsDuration = std::chrono::nanoseconds(static_cast<int64_t>(expire) * 1000 * 1000);
    } else {
        nsDuration = std::chrono::nanoseconds::max();
    }
    return async_send(interface_name, operation_name, request, std::move(func), nsDuration);
}

int32_t vbs::rpc::transport::TCPProxyTransport::fire_forget_send(const char* interface_name, const char* operation_name,
                                                                 const vbs::rpc::RpcMessageType* request) {
    uint32_t seq;
    uint32_t length;
    socket_lock.lock();
    {
        try {
            scdr.reset();
            scdr.jump(32);
            RpcLogDebug(RPC_CLIENT, "interface is " << interface_name << " operation is " << operation_name);
            scdr.serialize(interface_name);
            scdr.serialize(operation_name);
            if (request != NULL) {
                request->serialize(scdr);
            }
            int32_t magic_tail = RPCTAIL_MAGICNUM;
            scdr << 0;          /* server func ret, not used in request */
            scdr << magic_tail; /* msg tail magic num */

            int32_t magic_num = RPCHEAD_MAGICNUM;
            int32_t msg_code = RPC_MSG_FIRE_FORGET;
            seq = Client_Stat_Record.req_num;
            Client_Stat_Record.req_num++;
            uint32_t msg_seq = seq;
            length = (uint32_t)scdr.getSerializedDataLength() - 32;

            scdr.reset();
            scdr << magic_num;
            scdr << msg_code;
            scdr << msg_seq;
            scdr << length;

            RpcLogInfo(RPC_CLIENT, "client send request, server_ip: "
                                       << m_server_ip << ", interface: " << interface_name << ", operation: "
                                       << operation_name << ", msg_type: " << msg_code << ", sn: " << msg_seq);

        } catch (std::exception& ex) {  // LCOV_EXCL_START
            RpcLogError(RPC_CLIENT, vbs::rpc::ReturnMessage::SERIALIZE_FAILED,
                        "fire forget caught exception: " << ex.what());
            socket_lock.unlock();
            return vbs::rpc::ReturnMessage::SERIALIZE_FAILED;  // LCOV_EXCL_STOP
        }

        char* buffer = serializeBuffer.getBuffer();

        if (connect_flag) {
            std::unique_lock<std::mutex> lockWait(Sync_OverTime_Stat.mutexWait);

            if (Sync_OverTime_Stat.useflag == WaitFlag::INUSE) {
                RpcLogWarning(RPC_CLIENT, "sync too many requests");
                socket_lock.unlock();
                return vbs::rpc::ReturnMessage::OUT_OF_RESOURCES;
            }

            Sync_OverTime_Stat.useflag = WaitFlag::INUSE;
            Sync_OverTime_Stat.seqnum = seq;

            if (send(buffer, (length + 32))) {
                Sync_OverTime_Stat.useflag = WaitFlag::UNUSED;
                Sync_OverTime_Stat.seqnum = 0;
                Client_Stat_Record.req_success_num++;
                socket_lock.unlock();
            } else {
                Sync_OverTime_Stat.useflag = WaitFlag::UNUSED;  // LCOV_EXCL_START
                Sync_OverTime_Stat.seqnum = 0;
                Client_Stat_Record.req_fail_num++;
                socket_lock.unlock();
                return vbs::rpc::ReturnMessage::SEND_FAILED;  // LCOV_EXCL_STOP
            }
        } else {
            Client_Stat_Record.req_fail_num++;
            scdr.reset();
            socket_lock.unlock();
            if (TransportType::TCP == transportType) {
                RpcLogWarning(RPC_CLIENT, "client send request fail because remote server not found: " << m_server_ip);
            } else if (TransportType::LOCAL == transportType) {
                std::ifstream file(serverAddress_);
                if (!file.good()) {
                    RpcLogWarning(
                        RPC_CLIENT,
                        "ERROR: sync send err because local server not found and file not exists: " << serverAddress_);
                } else {
                    RpcLogWarning(RPC_CLIENT,
                                  "ERROR: sync send err because local server not found but file already exists: "
                                      << serverAddress_);
                }
                file.close();
            }
            return vbs::rpc::ReturnMessage::SERVER_NOT_FOUND;
        }
    }
    return vbs::rpc::ReturnMessage::OK;
}

int32_t vbs::rpc::transport::TCPProxyTransport::event_register(
    const char* interface_name, const char* operation_name,
    std::function<void(int32_t, vbs::rpc::RpcMessageType*)> func) {
    std::string m_interface_name = interface_name;
    std::string m_operation_name = operation_name;
    std::string event_name = m_interface_name + m_operation_name;
    uint32_t seq;
    uint32_t length;
    bool is_register = (func != nullptr) ? true : false;

    std::unique_lock<std::mutex> lock(sync_thread_lock);
    socket_lock.lock();
    {
        try {
            scdr.reset();
            scdr.jump(32);
            RpcLogDebug(RPC_CLIENT, "interface is " << interface_name << " operation is " << operation_name);
            scdr.serialize(interface_name);
            scdr.serialize(operation_name);

            int32_t magic_tail = RPCTAIL_MAGICNUM;
            scdr << 0;          /* server func ret, not used in request */
            scdr << magic_tail; /* msg tail magic num */

            int32_t magic_num = RPCHEAD_MAGICNUM;
            int32_t msg_code = is_register ? RPC_MSG_EVENT : RPC_MSG_EVENT_RESET;
            seq = Client_Stat_Record.req_num;
            Client_Stat_Record.req_num++;
            uint32_t msg_seq = seq;
            length = (uint32_t)scdr.getSerializedDataLength() - 32;

            scdr.reset();
            scdr << magic_num;
            scdr << msg_code;
            scdr << msg_seq;
            scdr << length;

            RpcLogInfo(RPC_CLIENT, "client register/unregister event, server_ip: "
                                       << m_server_ip << ", msg_type: " << msg_code << ", interface: " << interface_name
                                       << ", operation: " << operation_name);
        } catch (std::exception& ex) {  // LCOV_EXCL_START
            RpcLogError(RPC_CLIENT, vbs::rpc::ReturnMessage::SERIALIZE_FAILED,
                        "event register caught exception: " << ex.what());
            socket_lock.unlock();
            return vbs::rpc::ReturnMessage::SERIALIZE_FAILED;  // LCOV_EXCL_STOP
        }

        char* buffer = serializeBuffer.getBuffer();

        if (connect_flag) {
            std::unique_lock<std::mutex> lockWait(Sync_OverTime_Stat.mutexWait);

            if (Sync_OverTime_Stat.useflag == WaitFlag::INUSE) {
                RpcLogWarning(RPC_CLIENT, "sync too many requests");
                socket_lock.unlock();
                return vbs::rpc::ReturnMessage::OUT_OF_RESOURCES;
            }

            Sync_OverTime_Stat.useflag = WaitFlag::INUSE;
            Sync_OverTime_Stat.seqnum = seq;

            if (send(buffer, (length + 32))) {
                Client_Stat_Record.req_success_num++;
                socket_lock.unlock();
            } else {
                Sync_OverTime_Stat.useflag = WaitFlag::UNUSED;  // LCOV_EXCL_START
                Sync_OverTime_Stat.seqnum = 0;
                Client_Stat_Record.req_fail_num++;
                socket_lock.unlock();
                return vbs::rpc::ReturnMessage::SEND_FAILED;  // LCOV_EXCL_STOP
            }

            std::cv_status cvsts;
            std::chrono::nanoseconds expire(1000000000);
            cvsts = Sync_OverTime_Stat.condWait.wait_for(lockWait, expire);

            if ((cvsts == std::cv_status::timeout) && (Sync_OverTime_Stat.recv_pkt == false)) {
                Sync_OverTime_Stat.useflag = WaitFlag::UNUSED;
                Sync_OverTime_Stat.seqnum = 0;
                if (heartbeat_flag > m_proxyMB->m_heartbeat_threshold_count) {
                    RpcLogWarning(RPC_CLIENT, "remote server is not responding");
                    return vbs::rpc::ReturnMessage::SERVER_NOT_RESPONDING;
                } else {
                    RpcLogWarning(RPC_CLIENT, "client register/unregister event timeout, server_ip: "
                                                  << m_server_ip << ", interface: " << interface_name
                                                  << ", operation: " << operation_name);
                    return vbs::rpc::ReturnMessage::TIMEOUT;
                }
            } else if (Sync_OverTime_Stat.useflag == WaitFlag::INUSE) {
                int32_t code = msg_head.msg_type;
                int32_t usr_ret = vbs::rpc::ReturnMessage::UNKNOWN;
                size_t responseBufferUse = 0;
                char* responsebuf = (char*)calloc(msg_head.body_len, sizeof(char));
                int retCode = receive(responsebuf, msg_head.body_len, responseBufferUse);
                Sync_OverTime_Stat.recv_pkt = false;
                recv_lock.unlock();

                if (retCode >= 0) {
                    if (responseBufferUse > 0) {
                        vbsutil::ecdr::FastBuffer cdrBuffer(responsebuf, responseBufferUse);
                        vbsutil::ecdr::Cdr dcdr(cdrBuffer);

                        if (code == RPC_MSG_EVENT_ACK) {
                            std::string interface_name_r, operation_name_r;
                            try {
                                dcdr.deserialize(interface_name_r);
                                dcdr.deserialize(operation_name_r);
                            } catch (const std::exception& ex) {  // LCOV_EXCL_START
                                RpcLogError(RPC_CLIENT, vbs::rpc::ReturnMessage::CATCH_EXCEPTION,
                                            "sync send get interface&operation name caught exception: "
                                                << ex.what());  // LCOV_EXCL_STOP
                            }

                            // find dcdr class
                            if (interface_name_r.compare(interface_name) == 0 &&
                                operation_name_r.compare(operation_name) == 0) {

                                try {
                                    int32_t server_func_ret;
                                    uint32_t msg_tail;
                                    dcdr >> server_func_ret;
                                    dcdr >> msg_tail;
                                    usr_ret = server_func_ret;

                                    if (msg_tail != RPCTAIL_MAGICNUM) {
                                        RpcLogWarning(RPC_CLIENT,
                                                      "remote msg tail err tail is: "
                                                          << std::to_string(msg_tail) << " local msg tail is"
                                                          << std::to_string(RPCTAIL_MAGICNUM));  // LCOV_EXCL_LINE
                                    }
                                } catch (...) {  // LCOV_EXCL_START
                                    RpcLogInfo(RPC_CLIENT,
                                               "remote rpc server dose not support msg tail");  // LCOV_EXCL_STOP
                                }
                                Client_Stat_Record.rep_success_num++;
                            } else {
                                Client_Stat_Record.rep_fail_num++;  // LCOV_EXCL_START
                                RpcLogWarning(RPC_CLIENT, "ERROR: Bad reply, reply to other operation");
                                usr_ret = vbs::rpc::ReturnMessage::MESSAGE_ERROR;  // LCOV_EXCL_STOP
                            }
                        } else if (code == RPC_MSG_FAIL) {
                            Client_Stat_Record.rep_fail_num++;
                            int32_t err_return;
                            std::string errormsg;
                            try {
                                dcdr.deserialize(err_return);
                                dcdr.deserialize(errormsg);
                                RpcLogWarning(RPC_CLIENT,
                                              "server return : " << err_return << " err: " << errormsg.data());
                            } catch (const std::exception& ex) {  // LCOV_EXCL_START
                                RpcLogError(RPC_CLIENT, vbs::rpc::ReturnMessage::DESERIALIZE_FAILED,
                                            "sync send code -1 caught exception: " << ex.what());
                                err_return = vbs::rpc::ReturnMessage::DESERIALIZE_FAILED;  // LCOV_EXCL_STOP
                            }
                            usr_ret = err_return;
                        } else {
                            Client_Stat_Record.rep_fail_num++;  // LCOV_EXCL_START
                            RpcLogWarning(RPC_CLIENT, "ERROR: CDR message is not a reply or error message");
                            usr_ret = vbs::rpc::ReturnMessage::MESSAGE_ERROR;  // LCOV_EXCL_STOP
                        }
                    }
                } else {
                    RpcLogWarning(RPC_CLIENT, "ERROR: sync receive err because receive func return "  // LCOV_EXCL_START
                                                  << std::to_string(retCode));
                    usr_ret = vbs::rpc::ReturnMessage::CLIENT_INTERNAL_ERROR;  // LCOV_EXCL_STOP
                }
                Sync_OverTime_Stat.useflag = WaitFlag::UNUSED;
                Sync_OverTime_Stat.seqnum = 0;
                free(responsebuf);

                if (is_register) {
                    registerCallback(event_name, std::move(func));
                } else {
                    unregisterCallback(event_name);
                }

                return usr_ret;
            }
        } else {
            Client_Stat_Record.req_fail_num++;
            scdr.reset();
            socket_lock.unlock();
            if (TransportType::TCP == transportType) {
                RpcLogWarning(RPC_CLIENT,
                              "client register event fail because remote server not found: " << m_server_ip);
            } else if (TransportType::LOCAL == transportType) {
                std::ifstream file(serverAddress_);
                if (!file.good()) {
                    RpcLogWarning(
                        RPC_CLIENT,
                        "ERROR: sync send err because local server not found and file not exists: " << serverAddress_);
                } else {
                    RpcLogWarning(RPC_CLIENT,
                                  "ERROR: sync send err because local server not found but file already exists: "
                                      << serverAddress_);
                }
                file.close();
            }
            return vbs::rpc::ReturnMessage::SERVER_NOT_FOUND;
        }
    }

    return vbs::rpc::ReturnMessage::OK;
}

void vbs::rpc::transport::TCPProxyTransport::heartbeat(int32_t interval, int32_t threshold_count) {
    std::chrono::seconds expire(interval);

    while (1) {
        std::unique_lock<std::mutex> lockWait(Heartbeat_OverTime_Stat.mutexWait);
        if (delete_flag == true) {
            break;
        }
        std::cv_status cvsts = Heartbeat_OverTime_Stat.condWait.wait_for(lockWait, expire);

        if (cvsts == std::cv_status::timeout) {
            if (heartbeat_flag > threshold_count) {
                RpcLogDebug(RPC_CLIENT, "heartbeat failed: " << heartbeat_flag << " times no heartbeat response");
            }
            heartbeat_flag++;

            uint32_t seq;
            uint32_t length;
            socket_lock.lock();
            {
                try {
                    scdr.reset();
                    scdr.jump(32);
                    int32_t magic_tail = RPCTAIL_MAGICNUM;
                    scdr << 0;          /* server func ret, not used in request */
                    scdr << magic_tail; /* msg tail magic num */

                    int32_t magic_num = RPCHEAD_MAGICNUM;
                    int32_t msg_code = RPC_MSG_HEARTBEAT;
                    uint32_t msg_seq = 0;
                    seq = Client_Stat_Record.req_num;
                    Client_Stat_Record.req_num++;
                    length = (uint32_t)scdr.getSerializedDataLength() - 32;

                    scdr.reset();
                    scdr << magic_num;
                    scdr << msg_code;
                    scdr << msg_seq;
                    scdr << length;

                    RpcLogInfo(RPC_CLIENT, "client send heartbeat, server_ip: "
                                               << m_server_ip << ", heartbeat_flag: " << heartbeat_flag
                                               << ", msg_type: " << msg_code << ", sn: " << msg_seq);

                } catch (std::exception& ex) {  // LCOV_EXCL_START
                    RpcLogError(RPC_CLIENT, vbs::rpc::ReturnMessage::SERIALIZE_FAILED,
                                "heartbeat caught exception: " << ex.what());
                    socket_lock.unlock();
                    continue;  // LCOV_EXCL_STOP
                }

                char* buffer = serializeBuffer.getBuffer();

                if (connect_flag) {
                    if (Heartbeat_OverTime_Stat.useflag == WaitFlag::INUSE) {
                        RpcLogWarning(RPC_CLIENT, "heartbeat sync send too many requests");
                        socket_lock.unlock();
                        continue;
                    }

                    Heartbeat_OverTime_Stat.useflag = WaitFlag::INUSE;
                    Heartbeat_OverTime_Stat.seqnum = seq;

                    if (send(buffer, (length + 32))) {
                        Heartbeat_OverTime_Stat.useflag = WaitFlag::UNUSED;
                        Heartbeat_OverTime_Stat.seqnum = 0;
                        Client_Stat_Record.req_success_num++;
                        socket_lock.unlock();
                    } else {
                        Heartbeat_OverTime_Stat.useflag = WaitFlag::UNUSED;  // LCOV_EXCL_START
                        Heartbeat_OverTime_Stat.seqnum = 0;
                        Client_Stat_Record.req_fail_num++;
                        socket_lock.unlock();
                        RpcLogWarning(RPC_CLIENT, "heartbeat send fail");  // LCOV_EXCL_STOP
                    }
                } else {
                    Client_Stat_Record.req_fail_num++;
                    scdr.reset();
                    socket_lock.unlock();
                    RpcLogWarning(RPC_CLIENT, "client send heartbeat fail, server not found: " << m_server_ip);
                }
            }
        } else {
            if (delete_flag == true) {
                return;
            }
        }
    }
}

/* call this func must in socket lock */
void vbs::rpc::transport::TCPProxyTransport::clean_async() {
    for (int32_t i = 0; i < 10; i++) {
        if (OverTime_Stat[i].useflag == WaitFlag::INUSE) {
            std::unique_lock<std::mutex> lockWait(OverTime_Stat[i].mutexWait);
            OverTime_Stat[i].condWait.notify_one();
            lockWait.unlock();
        }
    }
}

/* call this func must in socket lock */
void vbs::rpc::transport::TCPProxyTransport::clean_sync() {
    std::unique_lock<std::mutex> lockWait(Sync_OverTime_Stat.mutexWait);
    if (Sync_OverTime_Stat.useflag == WaitFlag::INUSE) {
        Sync_OverTime_Stat.useflag = WaitFlag::UNUSED;
        Sync_OverTime_Stat.condWait.notify_one();
    }
    lockWait.unlock();
}

void vbs::rpc::transport::TCPProxyTransport::client_offline(const char* interface_name) {
    std::string m_interface_name = interface_name;
    uint32_t length;

    socket_lock.lock();
    {
        try {
            scdr.reset();
            scdr.jump(32);

            scdr.serialize(interface_name);

            int32_t magic_tail = RPCTAIL_MAGICNUM;
            scdr << 0;          /* server func ret, not used in request */
            scdr << magic_tail; /* msg tail magic num */

            int32_t magic_num = RPCHEAD_MAGICNUM;
            int32_t msg_code = RPC_MSG_OFFLINE;
            uint32_t msg_seq = 0;
            length = (uint32_t)scdr.getSerializedDataLength() - 32;

            scdr.reset();
            scdr << magic_num;
            scdr << msg_code;
            scdr << msg_seq;
            scdr << length;

            RpcLogInfo(RPC_CLIENT,
                       "client send offline, server_ip: " << m_server_ip << ", interface: " << interface_name
                                                          << ", msg_type: " << msg_code << ", sn: " << msg_seq);
        } catch (std::exception& ex) {  // LCOV_EXCL_START
            RpcLogError(RPC_CLIENT, vbs::rpc::ReturnMessage::SERIALIZE_FAILED,
                        "event register caught exception: " << ex.what());
            socket_lock.unlock();
            return;  // LCOV_EXCL_STOP
        }

        char* buffer = serializeBuffer.getBuffer();

        if (connect_flag) {
            std::unique_lock<std::mutex> lockWait(Sync_OverTime_Stat.mutexWait);

            if (Sync_OverTime_Stat.useflag == WaitFlag::INUSE) {
                RpcLogWarning(RPC_CLIENT, "sync too many requests");
                socket_lock.unlock();
                return;
            }

            if (send(buffer, (length + 32))) {
                Sync_OverTime_Stat.useflag = WaitFlag::UNUSED;
                Sync_OverTime_Stat.seqnum = 0;
                socket_lock.unlock();
            } else {
                Sync_OverTime_Stat.useflag = WaitFlag::UNUSED;  // LCOV_EXCL_START
                Sync_OverTime_Stat.seqnum = 0;
                socket_lock.unlock();
                return;  // LCOV_EXCL_STOP
            }
        } else {
            scdr.reset();
            socket_lock.unlock();
            return;
        }
    }

    return;
}
