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
#include "LocalServerTransport.h"
#include "../server/RpcServerTransportManager.h"

namespace vbs {
namespace rpc {
namespace transport {

class LocalSession : public Session {
 public:
    LocalSession(asio::io_service& io_service, LocalServerTransport* local_transport)
        : socket_(io_service), local_transport_(local_transport) {}

    virtual ~LocalSession() {}

    int32_t sync_send(void* data, size_t dataLength) { return local_transport_->sync_send(data, dataLength, this); }

    int32_t sync_recv(char* buffer, size_t bufferLength, size_t& dataToRead) {
        return local_transport_->sync_recv(buffer, bufferLength, dataToRead, this);
    }

    int32_t async_send(void* data, size_t dataLength) { return local_transport_->async_send(data, dataLength, this); }

    inline bool is_open() { return socket_.is_open(); }

    inline void shutdown() {
        try {
            socket_.shutdown(asio::local::stream_protocol::socket::shutdown_both);
        } catch (std::system_error& e) {
            RpcLogError(RPC_SERVER, ReturnMessage::CATCH_EXCEPTION, "socket shutdown fail");
        }
    }

    inline void close() {
        try {
            socket_.close();
        } catch (std::system_error& e) {                                                   // LCOV_EXCL_START
            RpcLogError(RPC_SERVER, ReturnMessage::CATCH_EXCEPTION, "socket close fail");  // LCOV_EXCL_STOP
        }
    }

    inline asio::local::stream_protocol::socket& socket() { return socket_; }

    inline char* buffer() { return buffer_; }

 private:
    char buffer_[MSG_HEADER_SIZE];
    asio::local::stream_protocol::socket socket_;
    LocalServerTransport* local_transport_;
};

class LocalTransportHandler {
 public:
    LocalTransportHandler(uint32_t worker_size)
        : io_service_worker_index_(1),
          io_services_(worker_size + 1),
          acceptor_(io_services_[0]),
          signals_(io_services_[0]) {}

    ~LocalTransportHandler() {}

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

    void stop(const std::string& path) {
        for (auto& io_service : io_services_) {
            io_service.stop();
        }
        for (auto& thread : threads_) {
            thread.join();
        }

        ::unlink(path.c_str());
    }

    int32_t init(const std::string& path) {
        try {
            acceptor_.open(asio::local::stream_protocol());
            acceptor_.bind(asio::local::stream_protocol::endpoint(path));
            acceptor_.listen();
        } catch (std::system_error& e) {  // LCOV_EXCL_START
            RpcLogError(RPC_SERVER, ReturnMessage::INITIALIZE_ERROR, "Error binding to " << path << " " << e.what());
            if (e.code() == asio::error::basic_errors::address_in_use) {
                RpcLogError(RPC_SERVER, ReturnMessage::INITIALIZE_ERROR,
                            "Oops! Another process is using this path now, please check it first.");
            }

            return ReturnMessage::INITIALIZE_ERROR;  // LCOV_EXCL_STOP
        }

        signals_.add(SIGINT);
        signals_.async_wait([path](const std::error_code& ec, int32_t signal_number) {
            if (!ec && signal_number == SIGINT) {
                RpcLogInfo(RPC_SERVER, "Ctrl + C is detected, remove tmp file " << path << ", then call exit(0)");
                ::unlink(path.c_str());
                exit(0);
            }
        });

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

    asio::local::stream_protocol::acceptor& acceptor() { return acceptor_; }

 private:
    uint32_t io_service_worker_index_;
    std::vector<std::thread> threads_;
    std::vector<asio::io_service> io_services_;
    std::vector<asio::executor_work_guard<asio::io_context::executor_type>> work_;
    asio::local::stream_protocol::acceptor acceptor_;
    asio::signal_set signals_;
};

LocalServerTransport::LocalServerTransport(server::RpcServerTransportManager* manager, const std::string& path,
                                           uint32_t threadpool_size)
    : ServerTransport(manager), m_local_cnt(0), m_path(path), m_accepting_session(nullptr) {
    m_handler = new LocalTransportHandler(threadpool_size);
}

LocalServerTransport::~LocalServerTransport() {
    if (m_handler != nullptr) {
        delete m_handler;
    }
}

int32_t LocalServerTransport::run() {
    int32_t ret = 0;

    if (m_handler == nullptr) {
        return ReturnMessage::INITIALIZE_ERROR;
    }

    ret = m_handler->init(m_path);
    if (ret != ReturnMessage::OK) {
        return ret;
    }

    start_accept();

    m_handler->run();

    return ReturnMessage::OK;
}

void LocalServerTransport::stop() {
    if (m_handler == nullptr) {
        return;
    }

    m_handler->stop(m_path);

    //shutdown may throw exceptions, thus use lock_guard
    {
        std::lock_guard<std::mutex> lock(m_mutex);

        if (m_accepting_session != nullptr) {
            m_accepting_session->close();
            delete m_accepting_session;
            m_accepting_session = nullptr;
        }

        for (const auto& local_session : m_session_set) {
            if (local_session->is_open()) {
                local_session->close();
                delete local_session;
            }
        }
    }
}

int32_t LocalServerTransport::sync_send(void* data, size_t dataLength, Session* session) {
    size_t bytes_sent = 0;
    LocalSession* local_session = nullptr;
    std::error_code ec;

    if (data == nullptr || session == nullptr) {
        return ReturnMessage::BAD_PARAMETER;
    }

    local_session = dynamic_cast<LocalSession*>(session);
    if (local_session == nullptr) {
        return ReturnMessage::BAD_PARAMETER;
    }

    m_mutex.lock();

    if (m_session_set.count(local_session) == 0) {
        m_mutex.unlock();
        return ReturnMessage::SEND_FAILED;
    }

    local_session->lock();
    bytes_sent = asio::write(local_session->socket(), asio::buffer(data, dataLength), asio::transfer_all(), ec);
    if (ec || bytes_sent != dataLength) {
        local_session->unlock();  // LCOV_EXCL_START
        m_mutex.unlock();
        RpcLogError(RPC_SERVER, ReturnMessage::SEND_FAILED, "send fail, error code = " << ec);
        return ReturnMessage::SEND_FAILED;  // LCOV_EXCL_STOP
    }
    local_session->unlock();

    m_mutex.unlock();

    RpcLogDebug(RPC_SERVER, "server send response : " << bytes_sent);

    return ReturnMessage::OK;
}

int32_t LocalServerTransport::sync_recv(char* buffer, size_t bufferLength, size_t& dataToRead, Session* session) {
    size_t expect_length = dataToRead;
    LocalSession* local_session = nullptr;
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

    local_session = dynamic_cast<LocalSession*>(session);
    if (local_session == nullptr) {
        return ReturnMessage::BAD_PARAMETER;
    }

    dataToRead = asio::read(local_session->socket(), asio::buffer(buffer, dataToRead), asio::transfer_all(), ec);
    if (ec == asio::error::eof || ec == asio::error::connection_reset) {
        return ReturnMessage::CONNECTION_CLOSE;
    } else if (dataToRead != expect_length) {
        RpcLogError(RPC_SERVER, ReturnMessage::RECV_FAILED, "read body fail");
    }

    return ReturnMessage::OK;
}

int32_t LocalServerTransport::async_send(void* data, size_t dataLength, Session* session) {
    LocalSession* local_session = nullptr;

    if (data == nullptr || session == nullptr) {
        return ReturnMessage::BAD_PARAMETER;
    }

    local_session = dynamic_cast<LocalSession*>(session);
    if (local_session == nullptr) {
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

    if (m_session_set.count(local_session) == 0) {
        m_mutex.unlock();
        return ReturnMessage::SEND_FAILED;
    }

    local_session->lock();
    asio::async_write(local_session->socket(), asio::buffer(data, dataLength), write_handler);
    local_session->unlock();

    m_mutex.unlock();

    return ReturnMessage::OK;
}

void LocalServerTransport::start_accept() {
    LocalSession* local_session = new LocalSession(m_handler->io_service(), this);
    m_accepting_session = local_session;

    RpcLogInfo(RPC_SERVER, "local transport start to accept");

    auto handle_accept = [this, local_session](const std::error_code& ec) {
        if (ec) {
            RpcLogWarning(RPC_SERVER, "Acceptor failed: " << ec.message());
            return;
        }

        m_mutex.lock();
        m_session_set.insert(local_session);
        m_accepting_session = nullptr;
        m_mutex.unlock();

        std::string remote_address = "LocalServerTransport" + std::to_string(m_local_cnt);

        m_manager->on_connection_created(remote_address, local_session);

        start_recv(local_session, m_local_cnt);

        m_local_cnt = (m_local_cnt > UINT32_MAX - 1) ? 1 : m_local_cnt + 1;

        start_accept();
    };

    m_handler->acceptor().async_accept(local_session->socket(), handle_accept);
}

void LocalServerTransport::start_recv(LocalSession* local_session, uint32_t local_cnt) {

    auto worker = [&, local_session, local_cnt](const std::error_code& ec, size_t dataToRead) {
        std::string remote_address = "LocalServerTransport" + std::to_string(local_cnt);
        if (ec.value() == 0) {
            if (dataToRead == MSG_HEADER_SIZE) {
                // timer.start();
                m_manager->on_message_received(remote_address, local_session->buffer());
                // timer.end();
                start_recv(local_session, local_cnt);
                return;
            } else {
                RpcLogError(RPC_SERVER, ReturnMessage::RECV_FAILED, "read header fail, recv: " << dataToRead);
            }
        } else if (ec == asio::error::eof || ec == asio::error::connection_reset) {
            RpcLogInfo(RPC_SERVER, "local transport async recv end, connection closed");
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
        m_session_set.erase(local_session);
        local_session->close();
        delete local_session;
        m_mutex.unlock();
    };

    asio::async_read(local_session->socket(), asio::buffer(local_session->buffer(), MSG_HEADER_SIZE), worker);
}

std::string& LocalServerTransport::path() {
    return m_path;
}

}  // namespace transport
}  // namespace rpc
}  // namespace vbs
