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

#include <cstdint>
#include <thread>
#include <functional>
#include <asio.hpp>
#include <utils/RpcTimer.h>
#include <utils/RpcLog.h>
#include <utils/Messages.h>
#include <utils/RpcReturnCode.hpp>
#include "TCPServerTransport.h"
#include "../server/RpcServerTransportManager.h"

namespace vbs {
namespace rpc {
namespace transport {

class TCPSession : public Session {
 public:
    TCPSession(asio::io_service& io_service, TCPServerTransport* tcp_transport)
        : socket_(io_service), tcp_transport_(tcp_transport) {}

    virtual ~TCPSession() {}

    int32_t sync_send(void* data, size_t dataLength) { return tcp_transport_->sync_send(data, dataLength, this); }

    int32_t sync_recv(char* buffer, size_t bufferLength, size_t& dataToRead) {
        return tcp_transport_->sync_recv(buffer, bufferLength, dataToRead, this);
    }

    int32_t async_send(void* data, size_t dataLength) { return tcp_transport_->async_send(data, dataLength, this); }

    inline void set_NoDelay() {
        try {
            socket_.set_option(asio::ip::tcp::no_delay(true));
        } catch (std::system_error& e) {
            RpcLogError(RPC_SERVER, ReturnMessage::CATCH_EXCEPTION, "set Nagle's algorithm fail: " << e.what());
        }
    }

    inline void set_KeepAlive() {
        try {
            socket_.set_option(asio::socket_base::keep_alive(true));
        } catch (std::system_error& e) {
            RpcLogError(RPC_SERVER, ReturnMessage::CATCH_EXCEPTION, "set tcp keep-alive fail: " << e.what());
        }
    }

    inline bool is_open() { return socket_.is_open(); }

    inline void shutdown() {
        try {
            socket_.shutdown(asio::ip::tcp::socket::shutdown_both);
        } catch (std::system_error& e) {
            RpcLogError(RPC_SERVER, ReturnMessage::CATCH_EXCEPTION, "socket shutdown fail: " << e.what());
        }
    }

    inline void close() {
        try {
            socket_.close();
        } catch (std::system_error& e) {
            RpcLogError(RPC_SERVER, ReturnMessage::CATCH_EXCEPTION, "socket close fail: " << e.what());
        }
    }

    inline asio::ip::tcp::socket& socket() { return socket_; }

    inline char* buffer() { return buffer_; }

 private:
    char buffer_[MSG_HEADER_SIZE];
    asio::ip::tcp::socket socket_;
    TCPServerTransport* tcp_transport_;
};

class TCPTransportHandler {
 public:
    TCPTransportHandler(uint32_t worker_size)
        : io_service_worker_index_(1), io_services_(worker_size + 1), acceptor_(io_services_[0]) {}

    ~TCPTransportHandler() {}

    void run() {
        for (uint32_t i = 0; i < io_services_.size(); i++) {
            work_.emplace_back(asio::make_work_guard(io_services_[i]));
            threads_.emplace_back([this, i]() {
#if defined(__unix__)
                std::string thread_name = "RPCSworker" + std::to_string(i);
                (void)pthread_setname_np(pthread_self(), thread_name.c_str());
#endif  // defined(__unix__)
                io_services_[i].run();
            });
        }
    }

    void stop() {
        for (auto& io_service : io_services_) {
            io_service.stop();
        }
        for (auto& thread : threads_) {
            thread.join();
        }
    }

    int32_t init(const std::string& ip_address) {
        uint16_t port = 0;
        size_t index = 0;
        std::string ip;

        index = ip_address.find(':', 1);
        ip = ip_address.substr(0, index);
        port = static_cast<uint16_t>(atoi(ip_address.substr(index + 1).c_str()));

        try {
            acceptor_.open(asio::ip::tcp::v4());
            acceptor_.set_option(asio::ip::tcp::acceptor::reuse_address(true));
            acceptor_.bind(asio::ip::tcp::endpoint(asio::ip::address::from_string(ip), port));
            acceptor_.listen();
        } catch (std::system_error& e) {
            RpcLogError(RPC_SERVER, ReturnMessage::INITIALIZE_ERROR,
                        "Error binding to " << ip_address << " " << e.what());
            if (e.code() == std::make_error_code(std::errc::address_not_available)) {
                RpcLogError(RPC_SERVER, ReturnMessage::INITIALIZE_ERROR,
                            "Oops! The ip and machine is not matched, please check it first.");
            }
            if (e.code() == asio::error::basic_errors::address_in_use) {
                RpcLogError(RPC_SERVER, ReturnMessage::INITIALIZE_ERROR,
                            "Oops! Another process is using this port now, please check it first.");
            }
            return ReturnMessage::INITIALIZE_ERROR;
        }

        return ReturnMessage::OK;
    }

    bool is_stopped() { return io_services_[0].stopped(); }

    asio::io_service& io_service() {
        uint8_t index = 0;

        if (io_services_.size() == 1) {
            return io_services_[index];
        }

        index = io_service_worker_index_;

        io_service_worker_index_++;

        if (io_service_worker_index_ >= io_services_.size()) {
            io_service_worker_index_ = 1;
        }

        return io_services_[index];
    }

    asio::ip::tcp::acceptor& acceptor() { return acceptor_; }

 private:
    uint32_t io_service_worker_index_;
    std::vector<std::thread> threads_;
    std::vector<asio::io_service> io_services_;
    std::vector<asio::executor_work_guard<asio::io_context::executor_type>> work_;
    asio::ip::tcp::acceptor acceptor_;
};

TCPServerTransport::TCPServerTransport(server::RpcServerTransportManager* manager, const std::string& ip_address,
                                       uint32_t threadpool_size)
    : ServerTransport(manager), m_conn_cnt(0), m_ip_address(ip_address), m_accepting_session(nullptr) {
    m_handler = new TCPTransportHandler(threadpool_size);
}

TCPServerTransport::~TCPServerTransport() {
    if (m_handler != nullptr) {
        delete m_handler;
    }
}

int32_t TCPServerTransport::run() {
    int32_t ret = 0;

    if (m_handler == nullptr) {
        return ReturnMessage::INITIALIZE_ERROR;
    }

    ret = m_handler->init(m_ip_address);
    if (ret != ReturnMessage::OK) {
        return ret;
    }

    start_accept();

    m_handler->run();

    return ReturnMessage::OK;
}

void TCPServerTransport::stop() {
    if (m_handler == nullptr) {
        return;
    }

    m_handler->stop();

    //shutdown may throw exceptions, thus use lock_guard
    {
        std::lock_guard<std::mutex> lock(m_mutex);

        if (m_accepting_session != nullptr) {
            m_accepting_session->close();
            delete m_accepting_session;
            m_accepting_session = nullptr;
        }

        for (const auto& tcp_session : m_session_set) {
            if (tcp_session->is_open()) {
                tcp_session->close();
                delete tcp_session;
            }
        }
    }
}

int32_t TCPServerTransport::sync_send(void* data, size_t dataLength, Session* session) {
    size_t bytes_sent = 0;
    TCPSession* tcp_session = nullptr;
    std::error_code ec;

    if (data == nullptr || session == nullptr) {
        return ReturnMessage::BAD_PARAMETER;
    }

    tcp_session = dynamic_cast<TCPSession*>(session);
    if (tcp_session == nullptr) {
        return ReturnMessage::BAD_PARAMETER;
    }

    m_mutex.lock();

    if (m_session_set.count(tcp_session) == 0) {  //in case connection close while send is calling
        m_mutex.unlock();
        return ReturnMessage::SEND_FAILED;
    }

    tcp_session->lock();
    bytes_sent = asio::write(tcp_session->socket(), asio::buffer(data, dataLength), asio::transfer_all(), ec);
    if (ec || bytes_sent != dataLength) {
        tcp_session->unlock();
        m_mutex.unlock();
        RpcLogError(RPC_SERVER, ReturnMessage::SEND_FAILED, "send fail, error code = " << ec);
        return ReturnMessage::SEND_FAILED;
    }
    tcp_session->unlock();

    m_mutex.unlock();

    RpcLogDebug(RPC_SERVER, "tcp transport send success : " << bytes_sent);

    return ReturnMessage::OK;
}

int32_t TCPServerTransport::sync_recv(char* buffer, size_t bufferLength, size_t& dataToRead, Session* session) {
    size_t expect_length = dataToRead;
    TCPSession* tcp_session = nullptr;
    std::error_code ec;

    if (buffer == nullptr || bufferLength == static_cast<size_t>(0) || session == nullptr) {
        return ReturnMessage::BAD_PARAMETER;
    }

    if (bufferLength < dataToRead) {
        dataToRead = 0U;
        return ReturnMessage::OUT_OF_RESOURCES;
    }

    if (dataToRead == 0) {
        return ReturnMessage::OK;
    }

    tcp_session = dynamic_cast<TCPSession*>(session);
    if (tcp_session == nullptr) {
        return ReturnMessage::BAD_PARAMETER;
    }

    dataToRead = asio::read(tcp_session->socket(), asio::buffer(buffer, dataToRead), asio::transfer_all(), ec);
    if (ec == asio::error::eof || ec == asio::error::connection_reset) {
        return ReturnMessage::CONNECTION_CLOSE;
    } else if (dataToRead != expect_length) {
        RpcLogError(RPC_SERVER, ReturnMessage::RECV_FAILED, "read body fail");
    }

    return ReturnMessage::OK;
}

int32_t TCPServerTransport::async_send(void* data, size_t dataLength, Session* session) {
    TCPSession* tcp_session = nullptr;

    if (data == nullptr || session == nullptr) {
        return ReturnMessage::BAD_PARAMETER;
    }

    tcp_session = dynamic_cast<TCPSession*>(session);
    if (tcp_session == nullptr) {
        return ReturnMessage::BAD_PARAMETER;
    }

    auto write_handler = [](const std::error_code& ec, std::size_t bytes_transferred) {
        if (!ec) {
            RpcLogDebug(RPC_SERVER, "server send event : " << bytes_transferred);
        } else {
            RpcLogError(RPC_SERVER, ReturnMessage::SEND_FAILED, "server send event fail: " << ec.message());
        }
    };

    m_mutex.lock();

    if (m_session_set.count(tcp_session) == 0) {
        m_mutex.unlock();
        return ReturnMessage::SEND_FAILED;
    }

    tcp_session->lock();
    asio::async_write(tcp_session->socket(), asio::buffer(data, dataLength), write_handler);
    tcp_session->unlock();

    m_mutex.unlock();

    return ReturnMessage::OK;
}

void TCPServerTransport::start_accept() {
    TCPSession* tcp_session = new TCPSession(m_handler->io_service(), this);
    m_accepting_session = tcp_session;

    RpcLogInfo(RPC_SERVER, "tcp transport start to accept");

    auto handle_accept = [this, tcp_session](const std::error_code& ec) {
        asio::ip::tcp::endpoint remote_endpoint;
        std::string remote_address;

        if (ec) {
            RpcLogWarning(RPC_SERVER, "Acceptor failed: " << ec.message());
            return;
        }

        m_conn_cnt = (m_conn_cnt > UINT32_MAX - 1) ? 1 : m_conn_cnt + 1;

        try {
            remote_endpoint = tcp_session->socket().remote_endpoint();
            remote_address = remote_endpoint.address().to_string() + ":" + std::to_string(remote_endpoint.port());
        } catch (...) {
            RpcLogWarning(RPC_SERVER, "get remote address fail, close this connection");
            remote_address = "TCPServerTransport" + std::to_string(m_conn_cnt);
        }

        RpcLogInfo(RPC_SERVER, "tcp transport accept connection from " << remote_address);

        m_mutex.lock();
        m_session_set.insert(tcp_session);
        m_accepting_session = nullptr;
        m_mutex.unlock();

        tcp_session->set_NoDelay();
        tcp_session->set_KeepAlive();

        m_manager->on_connection_created(remote_address, tcp_session);

        start_recv(std::move(remote_address), tcp_session);

        m_conn_cnt = (m_conn_cnt > UINT32_MAX - 2) ? 1 : m_conn_cnt + 2;

        start_accept();
    };

    m_handler->acceptor().async_accept(tcp_session->socket(), handle_accept);
}

void TCPServerTransport::start_recv(std::string remote_address, TCPSession* tcp_session) {
    auto worker = [&, remote_address = std::move(remote_address), tcp_session](const std::error_code& ec,
                                                                               size_t dataToRead) {
        if (ec.value() == 0) {
            if (dataToRead == MSG_HEADER_SIZE) {
                // timer.start();
                m_manager->on_message_received(remote_address, tcp_session->buffer());
                // timer.end();
                start_recv(remote_address, tcp_session);
                return;
            } else {
                RpcLogError(RPC_SERVER, ReturnMessage::RECV_FAILED, "read header fail, recv: " << dataToRead);
            }
        } else if (ec == asio::error::eof || ec == asio::error::connection_reset) {
            RpcLogInfo(RPC_SERVER, "tcp transport async recv end, connection closed: " << remote_address);
            m_manager->on_connection_destroyed(remote_address);
            // timer.print_average();
            // timer.reset();
        } else if (ec == asio::error::operation_aborted) {
            //currently here will not be called
            RpcLogInfo(RPC_SERVER, "operation aborted");
            m_manager->on_connection_destroyed(remote_address);
        } else {
            RpcLogError(RPC_SERVER, ReturnMessage::RECV_FAILED, "read fail, ec = " << ec.value());
            m_manager->on_connection_destroyed(remote_address);
        }

        m_mutex.lock();
        m_session_set.erase(tcp_session);
        tcp_session->close();
        delete tcp_session;
        m_mutex.unlock();
    };

    asio::async_read(tcp_session->socket(), asio::buffer(tcp_session->buffer(), MSG_HEADER_SIZE), worker);
}

std::string& TCPServerTransport::ip_address() {
    return m_ip_address;
}

}  // namespace transport
}  // namespace rpc
}  // namespace vbs
