# ==========================================
# FILE: server/tcp_server.py
# Полная доработка твоего решения под ЛР3
# Сохранён весь функционал:
# ECHO TIME CLOSE
# UPLOAD DOWNLOAD
# resume
# telnet/netcat
# несколько клиентов одновременно
# один поток + select()
# ==========================================

import os
import shlex
import socket
import time

from common.config import *

TRANSFER_CHUNK = 64 * 1024


class TCPClient:
    def __init__(self, conn, addr):
        self.want_close = False
        self.conn = conn
        self.addr = addr

        self.conn.setblocking(False)

        self.buffer = b''
        self.send_buffer = b''

        self.state = 'COMMAND'

        self.file = None
        self.filename = None
        self.filesize = 0
        self.offset = 0
        self.remaining = 0

        self.transfer_start = 0

        print(f"[+] TCP client {addr} connected")

    def fileno(self):
        return self.conn.fileno()

    def close(self):
        try:
            if self.file:
                self.file.close()
        except:
            pass

        try:
            self.conn.close()
        except:
            pass

        print(f"[-] TCP client {self.addr} disconnected")

    # ==========================================
    # select helpers
    # ==========================================
    def wants_write(self):
        return bool(self.send_buffer) or self.state == 'DOWNLOAD'

    # ==========================================
    # READ
    # ==========================================
    def handle_input(self):
        if self.state == 'UPLOAD':
            return self.handle_upload_chunk()

        try:
            data = self.conn.recv(65536)

        except BlockingIOError:
            return True

        except socket.error:
            return False

        if not data:
            return False

        self.buffer += data

        while b'\n' in self.buffer and self.state == 'COMMAND':
            raw, self.buffer = self.buffer.split(b'\n', 1)

            line = self.decode_line(raw)

            if line is None:
                continue

            if not self.process_command(line):
                return False

        return True

    def decode_line(self, raw):
        try:
            return raw.decode('utf-8').strip()
        except:
            self.queue("ERROR invalid text command\r\n")
            return None

    # ==========================================
    # WRITE
    # ==========================================
    def handle_output(self):
        if self.send_buffer:
            try:
                sent = self.conn.send(self.send_buffer)
                self.send_buffer = self.send_buffer[sent:]

            except BlockingIOError:
                return True

            except:
                return False

        if self.state == 'DOWNLOAD' and not self.send_buffer:
            return self.handle_download_chunk()

        if self.want_close and not self.send_buffer:
            return False

        return True

    def queue(self, text):
        self.send_buffer += text.encode()

    # ==========================================
    # COMMANDS
    # ==========================================
    def process_command(self, line):
        print(f"[TCP command] {self.addr}: {line}")

        parts = line.split(maxsplit=1)

        cmd = parts[0].upper()
        args = parts[1] if len(parts) > 1 else ''

        if cmd in ('CLOSE','QUIT','EXIT'):
            self.queue("BYE\r\n")
            self.want_close = True
            return True

        if cmd == 'ECHO':
            self.queue(args + "\r\n")
            return True

        if cmd == 'TIME':
            current = time.strftime("%Y-%m-%d %H:%M:%S")
            self.queue(current + "\r\n")
            return True

        if cmd == 'UPLOAD':
            return self.start_upload(args)

        if cmd == 'DOWNLOAD':
            return self.start_download(args)

        self.queue("ERROR unknown command\r\n")
        return True

    # ==========================================
    # UPLOAD
    # ==========================================
    def start_upload(self, args):
        try:
            parts = shlex.split(args)

            filename = parts[0]
            filesize = int(parts[1])
            offset = int(parts[2]) if len(parts) > 2 else 0

        except:
            self.queue("ERROR invalid args\r\n")
            return True

        temp_path = os.path.join(INCOMPLETE_DIR, filename)
        os.makedirs(INCOMPLETE_DIR, exist_ok=True)

        current_size = 0

        if os.path.exists(temp_path):
            current_size = os.path.getsize(temp_path)

        if current_size != offset:
            self.queue(f"ERROR expected offset {current_size}\r\n")
            return True

        if filesize < offset:
            self.queue("ERROR offset > filesize\r\n")
            return True

        self.file = open(temp_path, 'ab')

        self.filename = filename
        self.filesize = filesize
        self.offset = offset
        self.remaining = filesize - offset

        self.transfer_start = time.time()

        self.state = 'UPLOAD'

        self.queue(f"OK {current_size}\r\n")

        return True

    def handle_upload_chunk(self):
        try:
            chunk = self.conn.recv(min(TRANSFER_CHUNK, self.remaining))

        except BlockingIOError:
            return True

        except:
            return False

        if not chunk:
            return False

        self.file.write(chunk)
        self.remaining -= len(chunk)

        if self.remaining <= 0:
            self.finish_upload()

        return True

    def finish_upload(self):
        self.file.close()
        self.file = None

        src = os.path.join(INCOMPLETE_DIR, self.filename)
        dst = os.path.join(UPLOAD_DIR, self.filename)

        os.makedirs(UPLOAD_DIR, exist_ok=True)

        os.replace(src, dst)

        speed = self.calc_speed(self.filesize - self.offset)

        self.queue(
            f"UPLOAD complete. Speed: {speed:.2f} KB/s\r\n"
        )

        self.state = 'COMMAND'

    # ==========================================
    # DOWNLOAD
    # ==========================================
    def start_download(self, args):
        try:
            parts = shlex.split(args)

            filename = parts[0]
            offset = int(parts[1]) if len(parts) > 1 else 0

        except:
            self.queue("ERROR invalid args\r\n")
            return True

        filepath = os.path.join(UPLOAD_DIR, filename)

        if not os.path.exists(filepath):
            self.queue("ERROR file not found\r\n")
            return True

        filesize = os.path.getsize(filepath)

        if offset > filesize:
            self.queue("ERROR offset beyond file size\r\n")
            return True

        self.file = open(filepath, 'rb')
        self.file.seek(offset)

        self.filename = filename
        self.filesize = filesize
        self.offset = offset
        self.remaining = filesize - offset

        self.transfer_start = time.time()

        self.queue(f"OK {filesize} {offset}\r\n")

        self.state = 'DOWNLOAD'

        return True

    def handle_download_chunk(self):
        if self.remaining <= 0:
            self.finish_download()
            return True

        data = self.file.read(min(TRANSFER_CHUNK, self.remaining))

        if not data:
            self.finish_download()
            return True

        self.send_buffer += data
        self.remaining -= len(data)

        return True

    def finish_download(self):
        self.file.close()
        self.file = None

        speed = self.calc_speed(self.filesize - self.offset)

        self.queue(
            f"DOWNLOAD complete. Speed: {speed:.2f} KB/s\r\n"
        )

        self.want_close = True
        self.state='COMMAND'

    # ==========================================
    # speed
    # ==========================================
    def calc_speed(self, size):
        elapsed = time.time() - self.transfer_start

        if elapsed <= 0:
            return 0

        return size / elapsed / 1024