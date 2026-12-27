#include <cerrno>
#include <chrono>
#include <ctime>
#include <memory>
#include <semaphore.h>
#include <gtest/gtest.h>
#include <ur_client_library/comm/pipeline.h>

namespace
{
class EmptyProducer : public urcl::comm::IProducer<int>
{
public:
  bool tryGet(std::vector<std::unique_ptr<int>>&) override
  {
    return false;
  }
};

long start_nsec = -1;
timespec deadline;
bool fail_wait = false;
}  // namespace

extern "C" int __real_clock_gettime(clockid_t, timespec*);
extern "C" int __wrap_clock_gettime(clockid_t clock, timespec* ts)
{
  if (clock != CLOCK_REALTIME || start_nsec < 0)
    return __real_clock_gettime(clock, ts);
  // A past deadline lets the real semaphore time out immediately.
  *ts = timespec{ 100, start_nsec };
  return 0;
}

extern "C" int __real_sem_timedwait(sem_t*, const timespec*);
extern "C" int __wrap_sem_timedwait(sem_t* sem, const timespec* ts)
{
  deadline = *ts;
  if (fail_wait)
  {
    errno = EINVAL;
    return -1;
  }
  return __real_sem_timedwait(sem, ts);
}

TEST(PacketTimeout, empty_pipeline_at_second_boundary)
{
  EmptyProducer producer;
  urcl::comm::INotifier notifier;
  // Blocking RTDE reads wait 100 ms and the consumer thread waits 8 ms.
  for (int timeout_ms : { 100, 8 })
  {
    for (long offset : { -1L, 0L, 1L })
    {
      SCOPED_TRACE(timeout_ms);
      SCOPED_TRACE(offset);
      urcl::comm::Pipeline<int> pipeline(producer, "test", notifier);
      std::unique_ptr<int> packet;
      start_nsec = 1000000000L - timeout_ms * 1000000L + offset;
      const bool received = pipeline.getLatestProduct(packet, std::chrono::milliseconds(timeout_ms));
      start_nsec = -1;
      EXPECT_EQ(offset < 0 ? 100 : 101, deadline.tv_sec);
      EXPECT_EQ(offset < 0 ? 999999999L : offset, deadline.tv_nsec);
      EXPECT_FALSE(received);
      EXPECT_FALSE(packet);
    }
  }
}

TEST(PacketTimeout, failed_wait_preserves_next_packet)
{
  moodycamel::spsc_sema::Semaphore semaphore(0);
  moodycamel::BlockingReaderWriterQueue<std::unique_ptr<int>> queue(32);
  std::unique_ptr<int> packet;
  fail_wait = true;
  const bool acquired = semaphore.timedWait(100000);
  const bool received = queue.waitDequeTimed(packet, std::chrono::milliseconds(100));
  fail_wait = false;
  EXPECT_FALSE(acquired);
  ASSERT_FALSE(received);
  ASSERT_TRUE(queue.tryEnqueue(std::make_unique<int>(42)));
  ASSERT_TRUE(queue.waitDequeTimed(packet, std::chrono::milliseconds(100)));
  ASSERT_TRUE(packet);
  EXPECT_EQ(42, *packet);
}

int main(int argc, char* argv[])
{
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
