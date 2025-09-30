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

#ifndef INCLUDE_RPC_TRANSPORTS_PROXYTRANSPORT_H_
#define INCLUDE_RPC_TRANSPORTS_PROXYTRANSPORT_H_

#include "../utils/Statinfo.h"
#include "../utils/RpcDataType.hpp"
#include "../utils/RpcLog.h"
#include "../rpc_dll.h"
#include "../utils/Utilities.h"
#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <unordered_map>

namespace vbs {
namespace rpc {
class ProxyMB;

enum class WaitFlag : int32_t {
    UNUSED = 0,
    INUSE,
};

namespace strategy {
class ThreadPoolStrategy;
}

namespace transport {
class asio_io_context_impl;
class asio_io_context_work_impl;
class asio_steady_timer_impl;
class RpcAsyncTask;
class RpcAsyncTaskUnified;
class RpcAsyncTaskRtps;
class RpcAsyncTaskQueue;
struct OverTime {
    WaitFlag useflag;
    int32_t seqnum;
    std::mutex mutexWait;              // 互斥锁
    std::condition_variable condWait;  // 条件变量
    bool recv_pkt = false;

    OverTime() : useflag(WaitFlag::UNUSED), seqnum(0) {}
};

typedef std::function<void(int32_t, vbs::rpc::RpcMessageType*)> CallbackFunctionImpl;

/*!
 * @brief This interface is the base of all classes that implement a transport
 *        that can be used by the proxy.
 * @ingroup TRANSPORTMODULE
 */
class RPC_DllAPI ProxyTransport {
 public:
    //! \brief Default constructor.
    ProxyTransport();

    //! \brief Default destructor.
    virtual ~ProxyTransport();

    /*!
     * @brief Sets the threading strategy.
     * @param strategy Threading strategy.
     */
    inline void setStrategy(vbs::rpc::strategy::ThreadPoolStrategy& strategy) { m_strategy = &strategy; }

    /*!
     * @brief Gets the threading strategy.
     * @return Threading strategy.
     */
    inline vbs::rpc::strategy::ThreadPoolStrategy& getStrategy() const { return *m_strategy; }

    /*!
     * @brief Connection with a TCP server Success.
     * @return true if the operation is successful, false otherwise.
     */
    virtual void connect_success() = 0;
    virtual void connect_fail() = 0;

    /*!
     * @brief Abstract method. It must start a connection with the server.
     * @return true if the operation is successful, false otherwise.
     */
    virtual bool initconnect() = 0;

    /*!
     * @brief Abstract method. It must start a connection with the server.
     * @return true if the operation is successful, false otherwise.
     */
    virtual bool connect() = 0;

    /*!
     * @brief Abstract method. Get connection status with the server.
     * @return true if the operation is successful, false otherwise.
     */
    bool is_available() { return connect_flag == 1; }

    /*!
     * @brief Abstract method. It must send a request to the server.
     * @param buffer Buffer containing the request
     * @param bufferSize Buffer size
     * @return true if the operation is successful, false otherwise.
     */
    virtual bool send(const void* buffer, const size_t bufferSize) = 0;

    /*!
     * @brief Abstract method. It must receive a reply from the server.
     * @param buffer Buffer that will contain the HTTP message.
     * @param bufferSize Size of the buffer.
     * @param dataToRead Number of bytes received.
     * @return -1 if the operation fails.
     */
    virtual int receive(void* buffer, const size_t bufferSize, size_t& dataToRead) = 0;

    virtual void close_sockfd() = 0;

    virtual void shutdown() = 0;

    virtual bool reconnect() = 0;

    /*!
     * @brief
     * @return
     */
    RPC_DllAPI virtual void handle_recv() = 0;

    // 注册函数，将回调函数和字符串键注册到map中
    void registerCallback(const std::string& key, CallbackFunctionImpl callback) {
        std::unique_lock<std::mutex> lock(callbackImplMap_lock);
        callbackImplMap[key] = std::move(callback);
    }

    void unregisterCallback(const std::string& key) {
        std::unique_lock<std::mutex> lock(callbackImplMap_lock);
        callbackImplMap.erase(key);
    }

    CallbackFunctionImpl getEventCallback(const std::string& key) {
        std::unique_lock<std::mutex> lock(callbackImplMap_lock);
        auto it = callbackImplMap.find(key);
        if (it != callbackImplMap.end()) {
            return it->second;
        }
        return nullptr;  // Class not found
    }

    virtual int32_t sync_send(const char* const interface_name, const char* const operation_name,
                              const vbs::rpc::RpcMessageType* request, vbs::rpc::RpcMessageType* response,
                              std::chrono::nanoseconds expire) = 0;

    virtual int32_t async_send(const char* const interface_name, const char* const operation_name,
                               const vbs::rpc::RpcMessageType* request,
                               std::function<void(int32_t, vbs::rpc::RpcMessageType*)> func,
                               std::chrono::nanoseconds expire) = 0;

    virtual int32_t sync_send(const char* const interface_name, const char* const operation_name,
                              const vbs::rpc::RpcMessageType* request, vbs::rpc::RpcMessageType* response,
                              int32_t expire) = 0;

    virtual int32_t async_send(const char* const interface_name, const char* const operation_name,
                               const vbs::rpc::RpcMessageType* request,
                               std::function<void(int32_t, vbs::rpc::RpcMessageType*)> func, int32_t expire) = 0;

    virtual int32_t event_register(const char* interface_name, const char* operation_name,
                                   std::function<void(int32_t, vbs::rpc::RpcMessageType*)> func) = 0;

    virtual int32_t fire_forget_send(const char* interface_name, const char* operation_name,
                                     const vbs::rpc::RpcMessageType* request) = 0;

    virtual void heartbeat(int32_t interval, int32_t threshold_count) = 0;

    virtual void clean_async() = 0;

    virtual void clean_sync() = 0;

    virtual void client_offline(const char* interface_name) = 0;

    RpcAsyncTaskQueue* get_task_queue() { return m_taskqueue; }

    void run_task_queue();

    /*!
     * Stat Record
     */
    Client_Stat_Info Client_Stat_Record;

    /*!
     * Overtime Stat Record
     */
    OverTime OverTime_Stat[10];

    /*!
     * Sync Overtime Stat Record
     */
    OverTime Sync_OverTime_Stat;

    /*!
     * Heartbeat Overtime Stat Record
     */
    OverTime Heartbeat_OverTime_Stat;

    /*!
     * recv lock: receive message head and body;
     * socket_lock: socket access and delete
     */
    std::mutex recv_lock;
    std::mutex socket_lock;
    std::mutex sync_thread_lock;
    std::mutex callbackImplMap_lock;
    vbs::rpc::RpcHeader msg_head;
    // cdr
    vbsutil::ecdr::FastBuffer serializeBuffer;
    vbsutil::ecdr::Cdr scdr;
    int32_t connect_flag;
    bool delete_flag;
    bool close_flag;
    int32_t heartbeat_flag;
    vbs::rpc::ProxyMB* m_proxyMB;
    RpcAsyncTaskQueue* m_taskqueue;
    char* volatile rpc_message;
    volatile size_t rpc_message_size;

    // 退避算法相关成员变量
    std::chrono::steady_clock::time_point m_lastReconnectTime;               // 重连开始时间
    std::chrono::milliseconds m_currentBackoffInterval;                      // 当前退避间隔
    int m_reconnectCount;                                                    // 重连次数
    static constexpr std::chrono::milliseconds INITIAL_INTERVAL {10};        // 初始间隔10ms
    static constexpr std::chrono::milliseconds MAX_INTERVAL {3000};          // 最大间隔3秒
    static constexpr std::chrono::milliseconds STEADY_PHASE_DURATION {500};  // 稳定阶段持续时间500ms

 protected:
    /**
     * @brief 计算退避间隔时间
     * @return 当前应该等待的毫秒数
     */
    std::chrono::milliseconds calculateBackoffInterval();

    /**
     * @brief 重置退避算法状态
     */
    void resetBackoffState();

 private:
    vbs::rpc::strategy::ThreadPoolStrategy* m_strategy;
    std::map<std::string, CallbackFunctionImpl> callbackImplMap;
};

class RpcAsyncTask {
 public:
    friend class RpcAsyncTaskQueue;

    RpcAsyncTask(std::string& in_interface_name, std::string& in_operation_name, CallbackFunctionImpl func,
                 std::chrono::nanoseconds timeout, asio_io_context_impl* io_context, size_t id,
                 ProxyTransport* in_proxy_transport);

    virtual ~RpcAsyncTask();

    size_t getId() const { return id_; }
    void run();
    virtual void execute(int32_t rpcErrno) { (void)rpcErrno; }
    void cancel();
    bool isExecuted() const;

    CallbackFunctionImpl func_;
    std::chrono::nanoseconds timeout_;
    asio_steady_timer_impl* timer_;
    mutable std::mutex mutex_;
    std::string interface_name;
    std::string operation_name;
    vbs::rpc::transport::ProxyTransport* m_proxyTransport;
    size_t id_;
    int32_t stream_flag;
    int32_t seqnum;
    bool executed_;
    bool recv_pkt;
    bool is_canceled = false;
    std::mutex mutex_cond;
    std::condition_variable cond_executed;
};

class RpcAsyncTaskNormal : public RpcAsyncTask {
 public:
    friend class RpcAsyncTaskQueue;

    RpcAsyncTaskNormal(std::string& in_interface_name, std::string& in_operation_name, CallbackFunctionImpl func,
                       std::chrono::nanoseconds timeout, asio_io_context_impl* io_context, size_t id,
                       ProxyTransport* in_proxy_transport)
        : RpcAsyncTask(in_interface_name, in_operation_name, func, timeout, io_context, id, in_proxy_transport) {}

    void execute(int32_t rpcErrno) override;
};

class RpcAsyncTaskUnified : public RpcAsyncTask {
 public:
    friend class RpcAsyncTaskQueue;

    RpcAsyncTaskUnified(std::string& in_interface_name, std::string& in_operation_name, CallbackFunctionImpl func,
                        std::chrono::nanoseconds timeout, asio_io_context_impl* io_context, size_t id,
                        ProxyTransport* in_proxy_transport)
        : RpcAsyncTask(in_interface_name, in_operation_name, func, timeout, io_context, id, in_proxy_transport) {}

    void execute(int32_t rpcErrno) override;
};

class RpcAsyncTaskRtps : public RpcAsyncTask {
 public:
    friend class RpcAsyncTaskQueue;

    RpcAsyncTaskRtps(std::string& in_interface_name, std::string& in_operation_name, CallbackFunctionImpl func,
                     std::chrono::nanoseconds timeout, asio_io_context_impl* io_context, size_t id,
                     ProxyTransport* in_proxy_transport)
        : RpcAsyncTask(in_interface_name, in_operation_name, func, timeout, io_context, id, in_proxy_transport) {}

    void execute(int32_t rpcErrno) override;
};

class RpcAsyncTaskQueue {
 public:
    friend class RpcAsyncTask;

    RpcAsyncTaskQueue(ProxyTransport* in_proxy_transport);

    ~RpcAsyncTaskQueue();

    bool addTask(std::string& in_interface_name, std::string& in_operation_name, int32_t seqnum,
                 CallbackFunctionImpl func, std::chrono::nanoseconds timeout, ProxyTransport* in_proxy_transport);

    bool addTaskUnified(std::string& in_interface_name, std::string& in_operation_name, int32_t seqnum,
                        CallbackFunctionImpl func, std::chrono::nanoseconds timeout,
                        ProxyTransport* in_proxy_transport);

    bool addTaskRtps(std::string& in_interface_name, std::string& in_operation_name, int32_t seqnum,
                     CallbackFunctionImpl func, std::chrono::nanoseconds timeout, ProxyTransport* in_proxy_transport);

    bool executeTaskImmediately(size_t taskId, int32_t rpcErrno);

    void run();

    void stop();

    // 获取io_context
    asio_io_context_impl* get_io_context();

 private:
    std::unordered_map<size_t, std::shared_ptr<RpcAsyncTask>> task_map_;
    std::mutex queue_mutex_;
    bool stop_requested_;
    asio_io_context_impl* io_context_;
    ProxyTransport* m_proxyTransport;
    std::unique_ptr<std::thread> io_thread_;  // 新增：用于运行io_context的线程
    asio_io_context_work_impl* work_;         // 新增：作为成员变量
};

}  // namespace transport
}  // namespace rpc
}  // namespace vbs
#endif  // INCLUDE_RPC_TRANSPORTS_PROXYTRANSPORT_H_
