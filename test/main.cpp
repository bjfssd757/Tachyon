#include <Tachyon/scheduler.hpp>
#include <atomic>
#include <chrono>
#include <gtest/gtest.h>
#include <thread>


int main(int argc, char **argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}

class SchedulerTest : public ::testing::Test
{
protected:
    Tachyon::Scheduler* scheduler;

    void SetUp() override
    {
        scheduler = new Tachyon::Scheduler(4);
    }

    void TearDown() override
    {
        delete scheduler;
    }
};

TEST_F(SchedulerTest, SyncPolicy)
{
    int counter = 0;

    scheduler->schedule(
        [&counter]() mutable { counter++; },
        nullptr,
        Tachyon::Priority::Medium,
        "test group",
        Tachyon::ExecutionPolicyOptions(
            Tachyon::ExecutionPolicy::Sync
        )
    );

    EXPECT_EQ(counter, 1);

    scheduler->schedule(
        [&counter]() mutable { counter++; },
        nullptr,
        Tachyon::Priority::Medium,
        "test group",
        Tachyon::ExecutionPolicyOptions(
            Tachyon::ExecutionPolicy::Sync
        ),
        Tachyon::TaskOptions { .repeatCount = 3 }
    );

    EXPECT_EQ(counter, 4);
}

TEST_F(SchedulerTest, AsyncPolicy)
{
    std::atomic<bool> is_task_started{false};

    scheduler->schedule(
        [&is_task_started]() {
            std::this_thread::sleep_for(std::chrono::milliseconds(30));
            is_task_started.store(true);
        },
        nullptr, Tachyon::Priority::Medium, "async_group",
        Tachyon::ExecutionPolicyOptions(Tachyon::ExecutionPolicy::Async)
    );

    EXPECT_FALSE(is_task_started.load());

    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    EXPECT_TRUE(is_task_started.load());
}

TEST_F(SchedulerTest, DeadlinePolicy) {
    std::atomic<bool> reached_end_of_task{false};

    Tachyon::ExecutionPolicyOptions options(Tachyon::ExecutionPolicy::Deadline);
    options.deadline = std::chrono::milliseconds(50);

    scheduler->schedule(
        [&reached_end_of_task]() {
            tbb::parallel_for(0, 100000, [&reached_end_of_task](int i) {
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            });
            reached_end_of_task.store(true);
        },
        nullptr, Tachyon::Priority::Medium, "deadline_group", options
    );

    std::this_thread::sleep_for(std::chrono::milliseconds(150));

    EXPECT_FALSE(reached_end_of_task.load());
}

TEST_F(SchedulerTest, AffinityPolicy) {
    std::atomic<int> actual_thread_index{-1};

    int target_thread_id = 0; 

    Tachyon::ExecutionPolicyOptions options(Tachyon::ExecutionPolicy::Affinity);
    options.affinityId = target_thread_id;

    scheduler->schedule(
        [&actual_thread_index]() {
            actual_thread_index.store(tbb::this_task_arena::current_thread_index());
        },
        nullptr, Tachyon::Priority::Medium, "affinity_group", options
    );

    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    
    EXPECT_EQ(actual_thread_index.load(), target_thread_id);
}

TEST_F(SchedulerTest, LowPowerPolicy) {
    std::atomic<int> active_threads_count{0};
    std::atomic<int> max_observed_threads{0};

    scheduler->schedule(
        [&active_threads_count, &max_observed_threads]() {
            tbb::parallel_for(0, 100, [&active_threads_count, &max_observed_threads](int i) {
                int current = ++active_threads_count;

                int old_max = max_observed_threads.load();
                while (current > old_max && !max_observed_threads.compare_exchange_weak(old_max, current));

                std::this_thread::sleep_for(std::chrono::milliseconds(5));
                --active_threads_count;
            });
        },
        nullptr, Tachyon::Priority::Medium, "low_power_group",
        Tachyon::ExecutionPolicyOptions(Tachyon::ExecutionPolicy::LowPower)
    );

    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    EXPECT_LE(max_observed_threads.load(), 2);
}

TEST_F(SchedulerTest, NumaPolicy) {
    auto numa_nodes = tbb::info::numa_nodes();
    if (numa_nodes.size() < 2) {
        SUCCEED() << "NUMA nodes not found. Skip.";
        return;
    }

    std::atomic<int> actual_numa_id{-1};
    int target_numa_id = numa_nodes.back();

    Tachyon::ExecutionPolicyOptions options(Tachyon::ExecutionPolicy::NUMA);
    options.numaNodeId = target_numa_id;

    scheduler->schedule(
        [&actual_numa_id]() {
            actual_numa_id.store(tbb::this_task_arena::current_thread_index() >= 0 ? 0 : -1); 
        },
        nullptr, Tachyon::Priority::Medium, "numa_group", options
    );

    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    EXPECT_NE(actual_numa_id.load(), -1);
}
