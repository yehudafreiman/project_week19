class MongoLoaderConfig:
    def __init__(self):
        # טוען MONGO_URI מהסביבה
        pass

    def validate(self):
        pass

class GridFSStorage:
    def __init__(self, mongo_uri, logger):
        self.mongo_uri = mongo_uri
        self.logger = logger

    def save(self, file_stream, image_id):
        # שומר קובץ בינארי ומחזיר אישור
        pass

class MongoLoaderOrchestrator:
    def __init__(self, storage, logger):
        self.storage = storage
        self.logger = logger

    def handle_upload(self, request):
        # מטפל בבקשת POST ושומר ב-GridFS
        pass

    def run(self):
        pass