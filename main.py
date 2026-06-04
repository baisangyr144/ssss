import json
import time
import threading
import multiprocessing
import logging
from concurrent.futures import ThreadPoolExecutor
from abc import ABC, abstractmethod

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('app.log', encoding='utf-8'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


class DataProcessor(ABC):
    @abstractmethod
    def process(self, data):
        pass
    
    @abstractmethod
    def get_name(self):
        pass


class SumCalculator(DataProcessor):
    def process(self, data):
        return sum(data)
    
    def get_name(self):
        return "SumCalculator"


class AverageCalculator(DataProcessor):
    def process(self, data):
        if len(data) == 0:
            return 0
        return sum(data) / len(data)
    
    def get_name(self):
        return "AverageCalculator"


class DataLoader:
    @staticmethod
    def load_or_create_numbers(filename='numbers.json', target_size=10000000):
        try:
            with open(filename, 'r', encoding='utf-8') as f:
                numbers = json.load(f)
                logger.info(f"Загружено {len(numbers)} чисел из {filename}")
        except FileNotFoundError:
            logger.warning(f"Файл {filename} не найден. Создаю числа от 1 до 1000")
            numbers = list(range(1, 1001))
            DataLoader.save_numbers(numbers, filename)
        except json.JSONDecodeError as e:
            logger.error(f"Ошибка декодирования JSON: {e}")
            raise
        except Exception as e:
            logger.error(f"Неожиданная ошибка при загрузке файла: {e}")
            raise
        
        if len(numbers) < target_size:
            logger.info(f"Увеличиваю массив с {len(numbers)} до {target_size} элементов")
            original_len = len(numbers)
            while len(numbers) < target_size:
                numbers.extend(numbers[:min(original_len, target_size - len(numbers))])
            logger.info(f"Массив увеличен до {len(numbers)} элементов")
        
        return numbers[:target_size]
    
    @staticmethod
    def save_numbers(numbers, filename='numbers.json'):
        try:
            with open(filename, 'w', encoding='utf-8') as f:
                json.dump(numbers, f, ensure_ascii=False)
            logger.info(f"Сохранено {len(numbers)} чисел в {filename}")
        except Exception as e:
            logger.error(f"Ошибка сохранения файла: {e}")
            raise


class RaceConditionDemo:
    @staticmethod
    def increment_without_lock(counter, iterations):
        for _ in range(iterations):
            counter[0] += 1
    
    @staticmethod
    def increment_with_lock(counter, lock, iterations):
        for _ in range(iterations):
            with lock:
                counter[0] += 1
    
    @staticmethod
    def demonstrate_race_condition():
        logger.info("=" * 60)
        logger.info("Демонстрация состояния гонки")
        logger.info("=" * 60)
        
        iterations_per_thread = 100000
        num_threads = 10
        
        counter = [0]
        threads = []
        
        logger.info(f"Запуск {num_threads} потоков без блокировки (каждый {iterations_per_thread} итераций)")
        start_time = time.time()
        
        for _ in range(num_threads):
            t = threading.Thread(target=RaceConditionDemo.increment_without_lock, args=(counter, iterations_per_thread))
            threads.append(t)
            t.start()
        
        for t in threads:
            t.join()
        
        elapsed = time.time() - start_time
        expected = num_threads * iterations_per_thread
        logger.info(f"Без блокировки: ожидалось {expected}, получено {counter[0]}, разница {expected - counter[0]}")
        logger.info(f"Время выполнения: {elapsed:.4f} секунд")
        
        counter = [0]
        threads = []
        lock = threading.Lock()
        
        logger.info(f"\nЗапуск {num_threads} потоков С блокировкой (каждый {iterations_per_thread} итераций)")
        start_time = time.time()
        
        for _ in range(num_threads):
            t = threading.Thread(target=RaceConditionDemo.increment_with_lock, args=(counter, lock, iterations_per_thread))
            threads.append(t)
            t.start()
        
        for t in threads:
            t.join()
        
        elapsed = time.time() - start_time
        logger.info(f"С блокировкой: ожидалось {expected}, получено {counter[0]}, разница {expected - counter[0]}")
        logger.info(f"Время выполнения: {elapsed:.4f} секунд")


class DeadlockDemo:
    @staticmethod
    def task_with_deadlock(lock1, lock2, name):
        logger.info(f"{name}: попытка захватить lock1")
        with lock1:
            logger.info(f"{name}: захватил lock1")
            time.sleep(0.01)
            logger.info(f"{name}: попытка захватить lock2")
            with lock2:
                logger.info(f"{name}: захватил lock2")
    
    @staticmethod
    def task_without_deadlock(lock1, lock2, name):
        first, second = sorted([lock1, lock2], key=id)
        
        logger.info(f"{name}: попытка захватить первую блокировку")
        with first:
            logger.info(f"{name}: захватил первую блокировку")
            time.sleep(0.01)
            logger.info(f"{name}: попытка захватить вторую блокировку")
            with second:
                logger.info(f"{name}: захватил вторую блокировку")
    
    @staticmethod
    def demonstrate_deadlock():
        logger.info("\n" + "=" * 60)
        logger.info("Демонстрация взаимоблокировки")
        logger.info("=" * 60)
        
        lock_a = threading.Lock()
        lock_b = threading.Lock()
        
        logger.info("Запуск потоков с РАЗНЫМ порядком захвата (возможна взаимоблокировка)")
        
        thread1 = threading.Thread(
            target=DeadlockDemo.task_with_deadlock,
            args=(lock_a, lock_b, "Поток 1 (A→B)")
        )
        thread2 = threading.Thread(
            target=DeadlockDemo.task_with_deadlock,
            args=(lock_b, lock_a, "Поток 2 (B→A)")
        )
        
        thread1.start()
        thread2.start()
        
        thread1.join(timeout=2)
        thread2.join(timeout=2)
        
        if thread1.is_alive() or thread2.is_alive():
            logger.warning("Обнаружена ВЗАИМОБЛОКИРОВКА! Потоки не завершились.")
        
        logger.info("\n" + "=" * 60)
        logger.info("Исправление: одинаковый порядок захвата блокировок")
        logger.info("=" * 60)
        
        lock_a = threading.Lock()
        lock_b = threading.Lock()
        
        thread1 = threading.Thread(
            target=DeadlockDemo.task_without_deadlock,
            args=(lock_a, lock_b, "Поток 1")
        )
        thread2 = threading.Thread(
            target=DeadlockDemo.task_without_deadlock,
            args=(lock_a, lock_b, "Поток 2")
        )
        
        thread1.start()
        thread2.start()
        
        thread1.join()
        thread2.join()
        
        logger.info("Оба потока успешно завершились - взаимоблокировки нет")


def process_chunk(chunk):
    return sum(chunk)


def calculate_sum_multiprocessing(numbers, num_processes=None):
    if num_processes is None:
        num_processes = multiprocessing.cpu_count()
    
    chunk_size = len(numbers) // num_processes
    chunks = []
    
    for i in range(num_processes):
        start = i * chunk_size
        if i == num_processes - 1:
            end = len(numbers)
        else:
            end = (i + 1) * chunk_size
        chunks.append(numbers[start:end])
    
    with multiprocessing.Pool(processes=num_processes) as pool:
        partial_sums = pool.map(process_chunk, chunks)
    
    return sum(partial_sums)


def main():
    if __name__ == "__main__":
        logger.info("=" * 60)
        logger.info("Запуск приложения")
        logger.info("=" * 60)
        
        filename = 'numbers.json'
        target_size = 10000000
        
        try:
            numbers = DataLoader.load_or_create_numbers(filename, target_size)
            logger.info(f"Размер массива: {len(numbers)} элементов")
            
            logger.info("\n" + "=" * 60)
            logger.info("Сравнение производительности вычислений")
            logger.info("=" * 60)
            
            sum_calc = SumCalculator()
            avg_calc = AverageCalculator()
            
            logger.info(f"\nОднопроцессное вычисление суммы...")
            start_time = time.time()
            total_sum = sum_calc.process(numbers)
            single_time = time.time() - start_time
            logger.info(f"Сумма: {total_sum}")
            logger.info(f"Время (однопроцессно): {single_time:.4f} секунд")
            
            average = avg_calc.process(numbers)
            logger.info(f"Среднее арифметическое: {average:.4f}")
            
            logger.info(f"\nМногопроцессное вычисление суммы (multiprocessing.Pool)...")
            start_time = time.time()
            total_sum_mp = calculate_sum_multiprocessing(numbers)
            multi_time = time.time() - start_time
            logger.info(f"Сумма: {total_sum_mp}")
            logger.info(f"Время (multiprocessing): {multi_time:.4f} секунд")
            
            if multi_time > 0:
                speedup = single_time / multi_time
                logger.info(f"Ускорение: {speedup:.2f}x")
            
            logger.info(f"\nРезультаты совпадают: {total_sum == total_sum_mp}")
            
        except Exception as e:
            logger.error(f"Ошибка при обработке данных: {e}")
            return
        
        RaceConditionDemo.demonstrate_race_condition()
        
        DeadlockDemo.demonstrate_deadlock()
        
        logger.info("\n" + "=" * 60)
        logger.info("Работа программы завершена")
        logger.info("=" * 60)


if __name__ == "__main__":
    main()