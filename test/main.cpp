#include <Tachyon/Tachyon.hpp>
#include <gtest/gtest.h>

int main(int argc, char **argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}

class SchedulerTest : public ::testing::Test
{
protected:
    Tachyon::Tachyon* tachyon;

    void SetUp() override
    {
        tachyon = new Tachyon::Tachyon();
    }

    void TearDown() override
    {
        delete tachyon;
    }
};

TEST_F(SchedulerTest, SyncPolicy)
{
    int counter = 0;
    tachyon->submit(Tachyon::Task(
        [&counter]() { counter++; },
        Tachyon::Priority::Medium,
        Tachyon::TimePoint(5.0)
    ));

    tachyon->tick(3.0);

    EXPECT_EQ(counter, 0);

    tachyon->tick(3.0);

    EXPECT_EQ(counter, 1);
}
