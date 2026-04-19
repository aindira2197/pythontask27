class WindowProcessor:
    def __init__(self, window_size):
        self.window_size = window_size
        self.queue = []

    def process(self, data):
        self.queue.append(data)
        if len(self.queue) > self.window_size:
            self.queue.pop(0)
        return self.queue

class StreamingProcessor:
    def __init__(self):
        self.processors = []

    def add_processor(self, processor):
        self.processors.append(processor)

    def process(self, data):
        for processor in self.processors:
            data = processor.process(data)
        return data

class DataGenerator:
    def __init__(self):
        self.data = 0

    def generate_data(self):
        self.data += 1
        return self.data

window_processor1 = WindowProcessor(5)
window_processor2 = WindowProcessor(10)

streaming_processor = StreamingProcessor()
streaming_processor.add_processor(window_processor1)
streaming_processor.add_processor(window_processor2)

data_generator = DataGenerator()

for _ in range(20):
    data = data_generator.generate_data()
    result = streaming_processor.process(data)
    print(result)

class AdvancedWindowProcessor(WindowProcessor):
    def process(self, data):
        self.queue.append(data)
        if len(self.queue) > self.window_size:
            self.queue.pop(0)
        return sum(self.queue)

advanced_window_processor = AdvancedWindowProcessor(5)

streaming_processor.add_processor(advanced_window_processor)

for _ in range(20):
    data = data_generator.generate_data()
    result = streaming_processor.process(data)
    print(result)

class AnotherWindowProcessor(WindowProcessor):
    def process(self, data):
        self.queue.append(data)
        if len(self.queue) > self.window_size:
            self.queue.pop(0)
        return max(self.queue)

another_window_processor = AnotherWindowProcessor(10)

streaming_processor.add_processor(another_window_processor)

for _ in range(20):
    data = data_generator.generate_data()
    result = streaming_processor.process(data)
    print(result)

class CustomWindowProcessor(WindowProcessor):
    def __init__(self, window_size, func):
        super().__init__(window_size)
        self.func = func

    def process(self, data):
        self.queue.append(data)
        if len(self.queue) > self.window_size:
            self.queue.pop(0)
        return self.func(self.queue)

def custom_func(data):
    return sum(data)

custom_window_processor = CustomWindowProcessor(5, custom_func)

streaming_processor.add_processor(custom_window_processor)

for _ in range(20):
    data = data_generator.generate_data()
    result = streaming_processor.process(data)
    print(result)