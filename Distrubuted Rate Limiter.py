import time
import gevent
from gevent import socket, monkey; monkey.patch_all()
from gevent.pool import Pool
from gevent.server import StreamServer
from collections import namedtuple
from io import BytesIO

# Use exceptions to notify the connection-handling loop
class CommandError(Exception): pass
class Disconnect(Exception): pass

Error = namedtuple('Error', ('message',))

class ProtocolHandler(object):
    def __init__(self):
        self.handlers = {
            '+': self.handle_simple_string,
            '-': self.handle_error,
            ':': self.handle_integer,
            '$': self.handle_string,
            '*': self.handle_array
        }

    def handle_request(self, socket_file):
        first_byte = socket_file.read(1).decode('utf-8')
        if not first_byte:
            raise Disconnect()
        try:
            return self.handlers[first_byte](socket_file)
        except KeyError:
            raise CommandError(f'Unknown protocol byte: {first_byte}')

    def handle_simple_string(self, f): return f.readline().decode('utf-8').rstrip('\r\n')
    def handle_error(self, f): return Error(f.readline().decode('utf-8').rstrip('\r\n'))
    def handle_integer(self, f): return int(f.readline().decode('utf-8').rstrip('\r\n'))
    
    def handle_string(self, f):
        line = f.readline().decode('utf-8').rstrip('\r\n')
        if not line: return None
        length = int(line)
        if length == -1: return None
        return f.read(length + 2)[:-2].decode('utf-8')

    def handle_array(self, f):
        num_elements = int(f.readline().decode('utf-8').rstrip('\r\n'))
        return [self.handle_request(f) for _ in range(num_elements)]

    def write_response(self, socket_file, data):
        buff = BytesIO()
        self._write(buff, data)
        socket_file.write(buff.getvalue())
        socket_file.flush()

    def _write(self, buff, data):
        if isinstance(data, str):
            data = data.encode('utf-8')
            buff.write(b'$%d\r\n%s\r\n' % (len(data), data))
        elif isinstance(data, int):
            buff.write(b':%d\r\n' % data)
        elif isinstance(data, Error):
            buff.write(b'-%s\r\n' % data.message.encode('utf-8'))
        elif isinstance(data, (list, tuple)):
            buff.write(b'*%d\r\n' % len(data))
            for item in data: self._write(buff, item)
        elif data is None:
            buff.write(b'$-1\r\n')

class Server(object):
    def _start_cleanup_worker(self, interval = 10):
        def cleanup():
            while True:
                gevent.sleep(interval)
                now = time.sleep()
                expired_keys = [k for k, v in self._kv.items() if v['expires'] and v['expires'] < now]
                for k in expired_keys:
                    del self.kv[k]
                if expired_keys:
                    print(f"Cleanup: Removed {len(expired_keys)} expired keys.")
        gevent.spawn(cleanup)

    def __init__(self, host='127.0.0.1', port=6379, max_clients=64):
        self._pool = Pool(max_clients)
        self._server = StreamServer((host, port), self.connection_handler, spawn=self._pool)
        self._protocol = ProtocolHandler()
        self._kv = {}  # Format: {key: {"value": val, "expires": timestamp}}
        
    def get_commands(self):
        return {
            'GET': self.get,
            'SET': self.set,
            'RATELIMIT': self.ratelimit,
            'FLUSH': self.flush
        }

    def _is_expired(self, key):
        entry = self._kv.get(key)
        if entry and entry['expires'] and entry['expires'] < time.time():
            del self._kv[key]
            return True
        return False

    def get(self, key):
        if self._is_expired(key): return None
        return self._kv.get(key, {}).get('value')

    def set(self, key, value, ttl=None):
        expires = time.time() + int(ttl) if ttl else None
        self._kv[key] = {'value': value, 'expires': expires}
        return "OK"
    
    def flush(self):
        count = len(self._kv)
        self._kv.clear()
        return count

    def ratelimit(self, key, limit, window_seconds):
        """
        Implements a Fixed Window Rate Limiter.
        Usage: RATELIMIT user_123 5 60 (5 requests per 60s)
        """
        limit = int(limit)
        window = int(window_seconds)
        
        if self._is_expired(key):
            self.set(key, 1, ttl=window)
            return 1 # Allowed, first request
        
        current_val = self._kv[key]['value']
        if current_val < limit:
            self._kv[key]['value'] += 1
            return self._kv[key]['value'] # Allowed, return new count
        else:
            return Error("ERR_RATE_LIMIT_EXCEEDED")

    def connection_handler(self, conn, address):
        socket_file = conn.makefile('rwb')
        commands = self.get_commands()
        while True:
            try:
                data = self._protocol.handle_request(socket_file)
                if not data: break
                
                cmd = data[0].upper()
                if cmd in commands:
                    resp = commands[cmd](*data[1:])
                else:
                    resp = Error(f"Unknown command: {cmd}")
                
                self._protocol.write_response(socket_file, resp)
            except Disconnect: break
            except Exception as e:
                self._protocol.write_response(socket_file, Error(str(e)))

    def run(self):
        print("Redis Rate Limiter running on 127.0.0.1:6379...")
        self._start_cleanup_worker(interval=5)
        self._server.serve_forever()

if __name__ == '__main__':
    Server().run()