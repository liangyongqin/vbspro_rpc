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

#ifndef INCLUDE_RPC_UTILS_RPCTIMER_H_
#define INCLUDE_RPC_UTILS_RPCTIMER_H_

#include <chrono>
#include <iostream>

namespace vbs {
namespace rpc {

class RpcTimer {
 public:
    RpcTimer() : last_time(0), total_time_us(0), handler_count(0), max_time(0), min_time(0xFFFFFFFF) {}

    void start() { this->last_time = now(); }

    void end() {
        uint32_t interval = now() - this->last_time;
        // std::cout << "********** time interval : " << interval << "us **********\n";
        // std::cout << "\n";
        this->last_time = 0;
        this->total_time_us += interval;
        this->handler_count++;
        max_time = (max_time >= interval) ? max_time : interval;
        min_time = (min_time <= interval) ? min_time : interval;
    }

    void print_average() {
        if (handler_count == 0) {
            return;
        }
        uint32_t average = total_time_us / handler_count;
        std::cout << "**********current timer info**********\n";
        std::cout << "average time interval:" << average << "us\n";
        std::cout << "max time interval:" << max_time << "us\n";
        std::cout << "min time interval:" << min_time << "us\n";
    }

    void reset() {
        this->last_time = 0;
        this->total_time_us = 0;
        this->handler_count = 0;
    }

 private:
    uint32_t now() {
        auto now = std::chrono::system_clock::now();
        auto now_us = std::chrono::time_point_cast<std::chrono::microseconds>(now);
        auto value = now_us.time_since_epoch().count();
        return value;
    }

 private:
    uint32_t last_time;
    uint32_t total_time_us;
    uint32_t handler_count;
    uint32_t max_time;
    uint32_t min_time;
};

}  // namespace rpc
}  // namespace vbs

#endif  // INCLUDE_RPC_UTILS_RPCTIMER_H_
