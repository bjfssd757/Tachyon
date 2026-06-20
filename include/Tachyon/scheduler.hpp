#ifndef SCHEDULER_H
#define SCHEDULER_H

#include <chrono>
#include <functional>
#include <map>
#include <mutex>
#include <oneapi/tbb/info.h>
#include <oneapi/tbb/partitioner.h>
#include <oneapi/tbb/task_group.h>
#include <thread>
#include <unordered_map>
#include <oneapi/tbb/task_arena.h>
#include <oneapi/tbb/parallel_for.h>

namespace Tachyon
{

enum class Priority
{
    Low,
    Medium,
    High,
};

/// @brief Execution task policies for the Tachyon Scheduler.
/// Defines hardware resource allocation, latency requirements, and thread synchronization.
enum class ExecutionPolicy
{
    /// @brief Asynchronous execution (Fire-and-Forget).
    /// The task is dispatched immediately into the scheduler queues. The calling thread 
    /// does not block and continues execution. The task result is not waited upon.
    Async,

    /// @brief Synchronous blocking execution.
    /// The calling thread stalls completely and blocks until the task is fully finished.
    /// The invoking thread actively assists oneTBB workers in executing sub-tasks 
    /// to achieve maximum computation throughput.
    Sync,

    /// @brief Deadline-driven execution (Soft Real-Time).
    /// The task runs asynchronously but is bound by a strict execution timeout.
    /// If the task fails to complete within the specified timeframe, the infrastructure 
    /// automatically aborts it and cancels any nested parallel loops.
    Deadline,

    /// @brief Explicit cache-affinity execution (Thread Affinity).
    /// Guarantees that the task will be executed on a strictly designated hardware thread.
    /// Used to preserve CPU cache locality (L1/L2) across consecutive processing phases 
    /// targeting the same memory buffer.
    Affinity,

    /// @brief Architecture-specific NUMA execution (Non-Uniform Memory Access).
    /// Hard-isolates and schedules the task within a specific physical NUMA node (CPU socket).
    /// Eliminates remote memory access latencies. Intended exclusively for multi-socket 
    /// server-grade CPUs (Intel Xeon, AMD EPYC, Threadripper).
    NUMA,

    /// @brief Energy-efficient background execution (Low Power mode).
    /// Throttles parallelism (max 2 threads) and forces execution onto the efficient 
    /// CPU cores (E-cores). Perfect for heavy background workloads (compression, indexing, 
    /// logging) to prevent thermal throttling.
    LowPower
};

struct ExecutionPolicyOptions
{
    ExecutionPolicy policy;
    int numaNodeId = -1;
    int affinityId = -1;
    std::chrono::milliseconds deadline{0};

    ExecutionPolicyOptions(ExecutionPolicy policy,
        int numa_id = -1, int affinity_id = -1,
        std::chrono::milliseconds timeout = std::chrono::milliseconds(0))
        : policy(policy), numaNodeId(numa_id), affinityId(affinity_id), deadline(timeout) {}
};

struct TaskOptions
{
    std::chrono::milliseconds startAfterMs = std::chrono::milliseconds(0);
    size_t repeatCount = 1;
    std::chrono::milliseconds sleepMs = std::chrono::milliseconds(0);
};

class Scheduler
{
public:
    using Clock = std::chrono::steady_clock;
    using TimePoint = Clock::time_point;
    using TaskFunc = std::move_only_function<void()>;

    Scheduler(int max_tasks);
    ~Scheduler();

    template<class T>
    static inline constexpr bool always_false_v = false;

    template<typename Func, typename Ctx>
    uint64_t schedule(
        Func task,
        Ctx ctx,
        Priority priority,
        std::string_view group,
        ExecutionPolicyOptions policy,
        TaskOptions taskOptions = TaskOptions{}
    )
    {
        if (policy.policy == ExecutionPolicy::Sync)
        {
            tbb::task_arena* arena = nullptr;
            if (priority == Priority::High) arena = &m_highLoadTaskArena;
            else if (priority == Priority::Medium) arena = &m_mediumLoadTaskArena;
            else arena = &m_lowLoadTaskArena;

            auto [it, inserted] = m_taskGroups.try_emplace(group);
            auto& tg = it->second;

            dispatchSync(arena, std::make_shared<Task>(
                task, group, policy, priority,
                taskOptions.sleepMs, taskOptions.repeatCount
            ), tg);
            return 0;
        }

        return impl_schedule(
            [task = std::move(task)]() mutable { task(); },
            priority,
            group,
            policy,
            taskOptions
        );
    }

    void cancel(std::string_view group_name);
    void clear();
    size_t getTasksCount() const;


private:
    uint64_t impl_schedule(
        std::move_only_function<void()> task,
        Priority priority,
        std::string_view group,
        ExecutionPolicyOptions policy,
        TaskOptions taskOptions = TaskOptions{}
    );

    struct Task
    {
        TaskFunc func;
        size_t repeatCount = 1;
        std::chrono::milliseconds sleepMs = std::chrono::milliseconds(0);
        size_t executedCount = 0;
        std::string_view group_name;
        Priority priority = Priority::Medium;
        ExecutionPolicyOptions policy;

        Task(TaskFunc f, std::string_view group, ExecutionPolicyOptions policy,
            Priority priority = Priority::Medium,
            std::chrono::milliseconds sleep_time_ms = std::chrono::milliseconds(0),
            size_t repeat_count = 1)
            : func(std::move(f)), group_name(group), priority(priority),
            sleepMs(sleep_time_ms), policy(policy), repeatCount(repeat_count) {}

        template<typename Rep, typename Period>
        Task(TaskFunc f, std::string_view group, ExecutionPolicyOptions policy,
            std::chrono::duration<Rep, Period> sleep_time = std::chrono::milliseconds{0}, Priority priority = Priority::Medium,
            size_t repeat_count = 1)
            : func(std::move(f)), repeatCount(repeat_count), group_name(group), priority(priority),
            sleepMs(std::chrono::duration_cast<std::chrono::milliseconds>(sleep_time)),
            policy(policy) {}

        void execute()
        {
            if (!isExecuteAvailable()) return;
            func();
            executedCount++;
        }

        bool isExecuteAvailable() const { return executedCount < repeatCount; }
        bool isTaskNeedRepeating() const { return repeatCount > 1; }
        std::string_view getGroupName() const { return group_name; }
        Priority getPriority() const { return priority; }
        ExecutionPolicyOptions getPolicy() const { return policy; }
    };

    uint64_t m_nextId = 1;

    std::multimap<TimePoint, uint64_t> m_timeline;
    std::unordered_map<uint64_t, Task> m_tasks;
    std::unordered_map<std::string_view, tbb::task_group> m_taskGroups;
    std::vector<tbb::core_type_id> m_cores;

    tbb::task_arena m_lowLoadTaskArena;
    tbb::task_arena m_highLoadTaskArena;
    tbb::task_arena m_mediumLoadTaskArena;

    std::mutex m_mutex;
    std::condition_variable m_cv;
    std::thread m_managerThread;
    bool m_stop;

    void managerLoop();
    void handleTask(Task task);

    void dispatchSync(tbb::task_arena* arena, std::shared_ptr<Task> sharedTask, tbb::task_group& group);
    void dispatchWithDeadline(tbb::task_arena* arena, std::shared_ptr<Task> sharedTask, tbb::task_group& group, std::chrono::milliseconds timeout);
    void dispatchToSpecificThread(tbb::task_arena* arena, std::shared_ptr<Task> sharedTask, tbb::task_group& group, int affinity_id);
    void dispatchToNumaNode(std::shared_ptr<tbb::task_arena> arena, std::shared_ptr<Task> sharedTask);
    void dispatchLowPower(std::shared_ptr<tbb::task_arena> arena, std::shared_ptr<Task> sharedTask);
    void dispatchAsync(tbb::task_arena* arena, std::shared_ptr<Task> sharedTask, tbb::task_group& group);
};

}

#endif // SCHEDULER_H