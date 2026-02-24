class AnalyticsConfig:
    def __init__(self):
        pass

class TextAnalyzer:
    def __init__(self, logger):
        self.logger = logger

    def analyze(self, text):
        # מחזיר אובייקט מדדים (כמות מילים וכו')
        pass

class AnalyticsOrchestrator:
    def __init__(self, consumer, analyzer, publisher, logger):
        self.logger = logger

    def handle_event(self, event):
        pass

    def run(self):
        pass