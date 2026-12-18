from threading import Thread
from queue import Queue
import time
import logging

logging.basicConfig(
    filename="errors.log",
    level=logging.WARNING,
    format="%(asctime)s | %(threadName)s | %(levelname)s | %(message)s"
)

class ThreadPool:
    def __init__(self, size, retry_count=3, backoff=0.1):
        if size < 1:
            raise ValueError("size must be at least 1")

        self.retry_count = retry_count
        self.backoff = backoff

        # Общая очередь задач
        self.tasks = Queue(maxsize=10_000)

        # Список потоков
        self.threads = []

        # Запуск потоков в количестве size
        for _ in range(size):
            thread = Thread(target=self._worker)
            thread.start()
            self.threads.append(thread)

    # Добавление задачи в очередь 
    def submit(self, func, arg):
        self.tasks.put((func, arg))

    def _worker(self):
        while True:
            task = self.tasks.get()

            try:
                if task is None:
                    return

                func, arg = task

                for attempt in range(self.retry_count + 1):
                    try:
                        func(arg)
                        break

                    except Exception:
                        if attempt == self.retry_count:
                            logging.exception("Task failed: %r", task)
                            break

                        delay = self.backoff * (2 ** attempt)

                        logging.warning(
                            "Task %r failed. Retry %d in %.2f sec",
                            task, attempt + 1, delay
                        )

                        time.sleep(delay)

            finally:
                self.tasks.task_done()

    # Ждём завершение всех задач (wg.Wait())
    def wait(self):
        self.tasks.join()

    def shutdown(self):
        # Отправляем сигнал done потокам
        for _ in self.threads:
            self.tasks.put(None)

        # Ждём завершение всех потоков
        for thread in self.threads:
            thread.join()

def main():
    done = bytearray(1000000)

    attempts = 0

    def task(i):
        nonlocal attempts

        if i == 100:
            attempts += 1
            print(f"Attempt {attempts}")

            if attempts < 10:
                raise ValueError("Test error")

        done[i] = 1

    pool = ThreadPool(4)

    try:
        # Первая партия задач
        for i in range(500000):
            pool.submit(task, i)

        pool.wait()
        print("Tasks done:", sum(done))

        print("Pause for 3 sec...")
        time.sleep(3)

        # Вторая партия задач
        for i in range(500000, 1000000):
            pool.submit(task, i)

        pool.wait()
        print("Tasks done:", sum(done))

    finally:
        pool.shutdown()

    print("All threads are done")


if __name__ == "__main__":
    main()
