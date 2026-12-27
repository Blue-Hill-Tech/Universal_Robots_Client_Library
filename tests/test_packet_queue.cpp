// Waiting for a package must never report one that did not arrive. The linker wraps clock_gettime and
// sem_timedwait (see CMakeLists.txt), so that the tests can reach the exact second rollover.

#include <gtest/gtest.h>
#include <semaphore.h>
#include <cerrno>
#include <chrono>
#include <ctime>
#include <memory>
#include <vector>

#include <ur_client_library/comm/pipeline.h>

using namespace urcl;

namespace
{
struct TestPackage
{
  int value;
};

// Delivers nothing. The tests only look at the waiting side.
class SilentProducer : public comm::IProducer<TestPackage>
{
public:
  bool tryGet(std::vector<std::unique_ptr<TestPackage>>& products) override
  {
    return false;
  }
};

long start_nsec = -1;
bool fail_wait = false;
timespec deadline;
}  // namespace

extern "C" int __real_clock_gettime(clockid_t clock, timespec* ts);
extern "C" int __wrap_clock_gettime(clockid_t clock, timespec* ts)
{
  if (clock != CLOCK_REALTIME || start_nsec < 0)
    return __real_clock_gettime(clock, ts);
  // A time in the past lets the real sem_timedwait return at once.
  *ts = timespec{ 100, start_nsec };
  return 0;
}

extern "C" int __real_sem_timedwait(sem_t* sem, const timespec* abs_timeout);
extern "C" int __wrap_sem_timedwait(sem_t* sem, const timespec* abs_timeout)
{
  deadline = *abs_timeout;
  if (fail_wait)
  {
    errno = EINVAL;
    return -1;
  }
  return __real_sem_timedwait(sem, abs_timeout);
}

TEST(PacketQueue, no_package_at_exact_second_rollover)
{
  SilentProducer producer;
  comm::INotifier notifier;
  comm::Pipeline<TestPackage> pipeline(producer, "TEST_PIPELINE", notifier);

  for (long nsec : { 899999999L, 900000000L, 900000001L })
  {
    SCOPED_TRACE(nsec);
    std::unique_ptr<TestPackage> package;
    start_nsec = nsec;
    const bool received = pipeline.getLatestProduct(package, std::chrono::milliseconds(100));
    start_nsec = -1;

    EXPECT_FALSE(received);
    EXPECT_FALSE(package);
    EXPECT_EQ(deadline.tv_sec, nsec < 900000000L ? 100 : 101);
    EXPECT_EQ(deadline.tv_nsec, (nsec + 100000000L) % 1000000000L);
  }
}

TEST(PacketQueue, failed_wait_is_not_a_package)
{
  moodycamel::BlockingReaderWriterQueue<std::unique_ptr<TestPackage>> queue(32);
  std::unique_ptr<TestPackage> package;

  fail_wait = true;
  const bool received = queue.waitDequeTimed(package, std::chrono::milliseconds(8));
  fail_wait = false;
  EXPECT_FALSE(received);
  EXPECT_FALSE(package);

  // The next package still arrives.
  ASSERT_TRUE(queue.tryEnqueue(std::unique_ptr<TestPackage>(new TestPackage{ 42 })));
  ASSERT_TRUE(queue.waitDequeTimed(package, std::chrono::milliseconds(8)));
  ASSERT_TRUE(package);
  EXPECT_EQ(package->value, 42);
}

int main(int argc, char* argv[])
{
  ::testing::InitGoogleTest(&argc, argv);

  return RUN_ALL_TESTS();
}
