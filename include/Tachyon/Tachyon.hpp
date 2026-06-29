#ifndef SCHEDULER_H
#define SCHEDULER_H

#include <algorithm>
#include <atomic>
#include <cstring>
#include <functional>
#include <queue>
#include <string_view>
#include <unordered_set>
#include <vector>

#define MAX_LOGS_COUNT 1000
#define MAX_LOG_MSG_SIZE 128

namespace Tachyon
{

class Clock {
public:
    Clock() : m_now(0.0) {}

    double now() const {
        return m_now.load(std::memory_order_relaxed);
    }

    Clock& operator++() {
        m_now.fetch_add(1.0, std::memory_order_relaxed);
        return *this;
    }

    Clock operator++(int) {
        double old = m_now.fetch_add(1.0, std::memory_order_relaxed);
        return Clock(old);
    }

    Clock operator+(double delta) const {
        double current = m_now.load(std::memory_order_relaxed);
        return Clock(current + delta);
    }

    Clock& operator+=(double delta) {
        m_now.fetch_add(delta, std::memory_order_relaxed);
        return *this;
    }

private:
    explicit Clock(double init_time) : m_now(init_time) {}

    std::atomic<double> m_now = 0.0;
};

inline Clock operator+(double delta, const Clock& clock) {
    return clock + delta;
}


class TimePoint {
public:
    TimePoint(double point) : m_point(point) {}

    double left(Clock clock) {
        return m_point - clock.now();
    }

    bool operator!=(const TimePoint& other) const {
        return m_point != other.m_point;
    }

    bool operator>(const TimePoint& other) const {
        return m_point > other.m_point;
    }

    template<typename T>
    bool operator>(const T& other) const {
        return m_point > other;
    }

    template<typename T>
    bool operator<(const T& other) const {
        return m_point < other;
    }

    template<typename T>
    bool operator<=(const T& other) const {
        return m_point <= other;
    }

    template<typename T>
    bool operator>=(const T& other) const {
        return m_point >= other;
    }

    bool operator==(const TimePoint& other) const {
        return m_point == other.m_point;
    }

private:
    double m_point = 0.0;
};

enum class Priority {
    Low,
    Medium,
    High,
};

struct Task {
    TimePoint execute_at = TimePoint(0.0);
    std::function<void()> function = []() {};
    uint32_t id;
    Priority priority = Priority::Low;

    Task(std::function<void()> func, Priority priority, TimePoint execute_at)
        : function(func), execute_at(execute_at), priority(priority) {}
};

struct TaskComparator {
    bool operator()(const Task& left, const Task& right) const {
        if (left.execute_at != right.execute_at) {
            return left.execute_at > right.execute_at;
        }

        return left.priority < right.priority;
    }
};

struct Log {
    enum class Level {
        INFO, WARN, ERROR, TRACE, DEBUG
    };

    Level level = Level::INFO;
    TimePoint time = TimePoint(0.0);
    char text[MAX_LOG_MSG_SIZE];

    Log() = default;
    Log(TimePoint t, std::string_view content, Level l)
        : time(t), level(l)
    {
        size_t len = std::min(content.size(), sizeof(text) - 1);
        std:memcpy(text, content.data(), len);
        text[len] = '\0';        
    }
};

class Tachyon {
public:
    Tachyon() = default;
    ~Tachyon() = default;

    uint32_t submit(Task task);
    void cancel(uint32_t id);
    void tick(double delta);

    inline const Log* get_logs() const { return m_logs; }

private:
    std::priority_queue<Task, std::vector<Task>, TaskComparator> m_queue;
    std::unordered_set<uint32_t> m_canceled_ids;
    Clock m_clock;
    uint32_t m_last_id = 0;

    Log m_logs[MAX_LOGS_COUNT];
    uint16_t m_last_log_index = 0;

    void add_log(std::string_view text, Log::Level level) {
        m_logs[m_last_log_index] = Log(m_clock.now(), text, level);
        m_last_log_index++;

        if (m_last_log_index == MAX_LOGS_COUNT) {
            m_last_log_index = 0;
        }
    }

    void info(std::string_view text)  { add_log(text, Log::Level::INFO); }
    void error(std::string_view text) { add_log(text, Log::Level::ERROR); }
    void warn(std::string_view text)  { add_log(text, Log::Level::WARN); }
    void debug(std::string_view text) { add_log(text, Log::Level::DEBUG); }
    void trace(std::string_view text) { add_log(text, Log::Level::TRACE); }
};

}

#endif // SCHEDULER_H