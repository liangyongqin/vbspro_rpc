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

#include <unordered_map>
#include <asio.hpp>
#include <utils/RpcLog.h>
#include <utils/RpcReturnCode.hpp>
#include <utils/RpcScheduler.h>
#include <utils/Messages.h>

namespace vbs {
namespace rpc {

class AsioTimer {
 public:
    AsioTimer(asio::io_service& io_service)
        : exponential_(false),
          cur_cnt_(0),
          max_cnt_(0),
          cur_interval_(0),
          initial_interval_(0),
          task_(nullptr),
          timer_(io_service) {}

    ~AsioTimer() {}

    void init(task_callback task, uint32_t interval, int32_t times, bool exponential) {
        exponential_ = exponential;
        cur_cnt_ = times;
        max_cnt_ = times;
        cur_interval_ = std::chrono::milliseconds(interval);
        initial_interval_ = std::chrono::milliseconds(interval);
        task_ = std::move(task);
    }

    void handle(const std::error_code& ec) {
        if (ec) {
            return;
        }

        task_();

        schedule();
    }

    void schedule() {
        if (cur_cnt_ == 0) {
            return;
        }

        cur_cnt_ = (cur_cnt_ > 0) ? (cur_cnt_ - 1) : cur_cnt_;

        timer_.expires_after(cur_interval_);
        timer_.async_wait(std::bind(&vbs::rpc::AsioTimer::handle, this, std::placeholders::_1));

        cur_interval_ = exponential_ ? (cur_interval_ * 2) : cur_interval_;
    }

    void cancel() { timer_.cancel(); }

    void reset() {
        timer_.cancel();

        cur_cnt_ = max_cnt_;
        cur_interval_ = initial_interval_;

        schedule();
    }

 private:
    bool exponential_;
    int32_t cur_cnt_;
    int32_t max_cnt_;
    std::chrono::milliseconds cur_interval_;
    std::chrono::milliseconds initial_interval_;
    std::function<void()> task_;
    asio::steady_timer timer_;
};

class RpcTimerManager {
 public:
    RpcTimerManager() : timer_cnt(0), io_service_(), work_(io_service_) {
        run_thread_ = new std::thread([&]() {
#if defined(__unix__)
            std::string thread_name = "RPCTimerManager";
            (void)pthread_setname_np(pthread_self(), thread_name.c_str());
#endif  // defined(__unix__)
            io_service_.run();
        });
    }

    ~RpcTimerManager() {
        io_service_.stop();

        if (run_thread_ != nullptr) {
            run_thread_->join();
            delete run_thread_;
            run_thread_ = nullptr;
        }
    }

    uint32_t schedule(task_callback task, uint32_t interval, int32_t times, bool exponential) {

        timer_cnt = (timer_cnt == UINT32_MAX) ? 1 : (timer_cnt + 1);

        AsioTimer* timer = new AsioTimer(io_service_);

        timer_table[timer_cnt] = timer;

        timer->init(std::move(task), interval, times, exponential);

        timer->schedule();

        return timer_cnt;
    }

    int32_t reset(uint32_t timer_id) {
        if (timer_table.count(timer_id) == 0) {
            return ReturnMessage::ILLEGAL_OPERATION;
        }

        timer_table[timer_id]->reset();

        return ReturnMessage::OK;
    }

    int32_t cancel(uint32_t timer_id) {
        if (timer_table.count(timer_id) == 0) {
            return ReturnMessage::ILLEGAL_OPERATION;
        }

        timer_table[timer_id]->cancel();

        delete timer_table[timer_id];

        timer_table.erase(timer_id);

        return ReturnMessage::OK;
    }

    void cancel_all() {
        for (auto timer_info : timer_table) {
            timer_table[timer_info.first]->cancel();
            delete timer_table[timer_info.first];
        }

        timer_table.clear();
    }

 public:
    uint32_t timer_cnt;
    std::thread* run_thread_;
    asio::io_service io_service_;
    asio::io_service::work work_;
    std::unordered_map<int32_t, AsioTimer*> timer_table;
};

RpcScheduler::RpcScheduler() : m_timer_manager(nullptr) {}

RpcScheduler::~RpcScheduler() {}

void RpcScheduler::run() {
    m_timer_manager = new RpcTimerManager();
}

void RpcScheduler::stop() {
    if (m_timer_manager != nullptr) {
        m_timer_manager->cancel_all();
        delete m_timer_manager;
        m_timer_manager = nullptr;
    }
}

int32_t RpcScheduler::cancel(uint32_t timer_id) {
    return m_timer_manager->cancel(timer_id);
}

int32_t RpcScheduler::reset(uint32_t timer_id) {
    return m_timer_manager->reset(timer_id);
}

uint32_t RpcScheduler::schedule(task_callback task, uint32_t interval) {
    return m_timer_manager->schedule(std::move(task), interval, -1, false);
}

uint32_t RpcScheduler::schedule(task_callback task, uint32_t interval, int32_t times, bool exponential) {
    return m_timer_manager->schedule(std::move(task), interval, times, exponential);
}

}  // namespace rpc
}  // namespace vbs
