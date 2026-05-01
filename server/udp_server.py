# FILE: server/udp_server.py

import os
import time
import struct

from common.config import *


def now():
    return time.time()


def send_text(sock, addr, text):
    sock.sendto(text.encode(), addr)


def packet_count(size):
    return (size + UDP_DATA_SIZE - 1) // UDP_DATA_SIZE


class UDPSession:
    def __init__(self, sock, addr):
        self.sock = sock
        self.addr = addr

        self.state = 'COMMAND'
        self.inbox = []

        self.last_activity = now()

        self.file = None
        self.filename = ''
        self.filesize = 0
        self.offset = 0
        self.start_time = 0

        self.upload_base = 0
        self.upload_chunks = {}

        self.download_base = 0
        self.next_seq = 0
        self.total_packets = 0
        self.sent_cache = {}

        print(f"[+] UDP client {addr}")

    def touch(self):
        self.last_activity = now()

    def expired(self):
        return now() - self.last_activity > 60

    def close(self):
        try:
            if self.file:
                self.file.close()
        except:
            pass

        print(f"[-] UDP client {self.addr}")

    def push_packet(self, data):
        self.inbox.append(data)
        self.touch()

    def send_ack(self, seq):
        self.sock.sendto(struct.pack('!I', seq), self.addr)

    def speed_kb(self, size):
        dt = now() - self.start_time
        if dt <= 0:
            return 0
        return size / dt / 1024

    def on_packet(self, data):
        if self.state == 'COMMAND':
            self.handle_command_packet(data)
            return
        self.push_packet(data)

    def handle_command_packet(self, data):
        try:
            line = data.decode().strip()
        except:
            return

        if not line:
            return

        print(f"[UDP command] {self.addr}: {line}")

        parts = line.split(maxsplit=1)

        cmd = parts[0].upper()
        args = parts[1] if len(parts) > 1 else ''

        if cmd == 'TIME':
            self.cmd_time()
            return

        if cmd == 'ECHO':
            self.cmd_echo(args)
            return

        if cmd in ('QUIT', 'EXIT', 'CLOSE'):
            self.cmd_close()
            return

        if cmd == 'UPLOAD':
            self.cmd_upload(args)
            return

        if cmd == 'DOWNLOAD':
            self.cmd_download(args)
            return

        send_text(self.sock, self.addr, "ERROR unknown command\n")

    def cmd_time(self):
        send_text(self.sock, self.addr, time.strftime("%Y-%m-%d %H:%M:%S") + "\n")

    def cmd_echo(self, text):
        send_text(self.sock, self.addr, text + "\n")

    def cmd_close(self):
        send_text(self.sock, self.addr, "BYE\n")
        self.state = 'CLOSED'

    def cmd_upload(self, args):
        try:
            parts = args.split()
            filename = os.path.basename(parts[0])
            filesize = int(parts[1])
            offset = int(parts[2]) if len(parts) > 2 else 0
        except:
            send_text(self.sock, self.addr, "ERROR bad args\n")
            return

        os.makedirs(INCOMPLETE_DIR, exist_ok=True)

        path = os.path.join(INCOMPLETE_DIR, filename)

        current = 0

        if os.path.exists(path):
            current = os.path.getsize(path)

        if current != offset:
            send_text(self.sock, self.addr, f"ERROR {current}\n")
            return

        self.file = open(path, 'r+b' if os.path.exists(path) else 'wb')
        self.file.seek(offset)

        self.filename = filename
        self.filesize = filesize
        self.offset = offset

        self.upload_base = offset // UDP_DATA_SIZE
        self.upload_chunks = {}

        self.start_time = now()

        self.state = 'UPLOAD'

        print(f"[UDP command] {self.addr}: UPLOAD {filename} {filesize} {offset}")
        print(f"[UDP upload start] {self.addr} file={filename} size={filesize} offset={offset}")

        send_text(self.sock, self.addr, f"OK {current}\n")

    def cmd_download(self, args):
        try:
            parts = args.split()
            filename = os.path.basename(parts[0])
            offset = int(parts[1]) if len(parts) > 1 else 0
        except:
            send_text(self.sock, self.addr, "ERROR bad args\n")
            return

        path = os.path.join(UPLOAD_DIR, filename)

        if not os.path.exists(path):
            send_text(self.sock, self.addr, "ERROR no file\n")
            return

        self.file = open(path, 'rb')

        self.filesize = os.path.getsize(path)

        self.file.seek(offset)

        self.filename = filename
        self.offset = offset

        self.download_base = offset // UDP_DATA_SIZE
        self.next_seq = self.download_base

        self.total_packets = packet_count(self.filesize)

        self.sent_cache = {}

        self.start_time = now()

        self.state = 'DOWNLOAD'

        print(f"[UDP command] {self.addr}: DOWNLOAD {filename} {offset}")
        print(f"[UDP download start] {self.addr} file={self.filename} size={self.filesize} offset={self.offset}")

        send_text(self.sock, self.addr, f"OK {self.filesize} {offset}\n")

    def tick_upload(self):
        count = 0

        while self.inbox and count < 1024:
            count += 1

            data = self.inbox.pop(0)

            if len(data) < 4:
                continue

            seq = struct.unpack('!I', data[:4])[0]

            if seq < self.upload_base:
                continue

            if seq >= self.upload_base + WINDOW_SIZE:
                continue

            if seq not in self.upload_chunks:
                self.upload_chunks[seq] = data[4:]

        moved = False

        while self.upload_base in self.upload_chunks:
            chunk = self.upload_chunks.pop(self.upload_base)

            self.file.write(chunk)

            self.upload_base += 1
            moved = True

        self.file.flush()

        if moved:
            self.send_ack(self.upload_base)

        current = self.file.tell()

        if current >= self.filesize:
            self.finish_upload()

    def finish_upload(self):
        self.file.close()
        self.file = None

        src = os.path.join(INCOMPLETE_DIR, self.filename)
        dst = os.path.join(UPLOAD_DIR, self.filename)

        os.makedirs(UPLOAD_DIR, exist_ok=True)

        os.replace(src, dst)

        speed = self.speed_kb(self.filesize - self.offset)

        print(f"[UDP upload done] {self.addr} file={self.filename} speed={speed:.2f} KB/s")

        send_text(self.sock, self.addr, f"UPLOAD complete {speed:.2f} KB/s\n")

        self.state = 'COMMAND'

    def tick_download(self):
        if not self.file:
            return

        self.read_download_acks()
        self.resend_old_packets()
        self.send_new_packets()

        if self.download_base >= self.total_packets and not self.sent_cache:
            self.finish_download()

    def read_download_acks(self):
        best = self.download_base

        count = 0

        while self.inbox and count < 4096:
            count += 1

            data = self.inbox.pop(0)

            if len(data) != 4:
                continue

            ack = struct.unpack('!I', data)[0]

            if ack > best:
                best = ack

        if best > self.download_base:
            self.download_base = best

            remove = []

            for seq in self.sent_cache:
                if seq < best:
                    remove.append(seq)

            for seq in remove:
                del self.sent_cache[seq]

    def resend_old_packets(self):
        t = now()

        resent = 0
        limit = 4

        for seq in sorted(self.sent_cache.keys()):
            if resent >= limit:
                return

            packet, ts = self.sent_cache[seq]

            if t - ts < UDP_TIMEOUT:
                continue

            try:
                self.sock.sendto(packet, self.addr)
            except BlockingIOError:
                return
            except OSError:
                return

            self.sent_cache[seq] = (packet, t)

            resent += 1

    def send_new_packets(self):
        sent = 0
        limit = 32

        while (
            self.next_seq < self.download_base + WINDOW_SIZE
            and self.next_seq < self.total_packets
            and sent < limit
        ):
            data = self.file.read(UDP_DATA_SIZE)

            if not data:
                return

            packet = struct.pack('!I', self.next_seq) + data

            try:
                self.sock.sendto(packet, self.addr)
            except BlockingIOError:
                return
            except OSError:
                return

            self.sent_cache[self.next_seq] = (packet, now())

            self.next_seq += 1
            sent += 1

    def finish_download(self):
        self.file.close()
        self.file = None

        speed = self.speed_kb(self.filesize - self.offset)

        print(f"[UDP download done] {self.addr} file={self.filename} speed={speed:.2f} KB/s")

        send_text(self.sock, self.addr, f"DOWNLOAD complete {speed:.2f} KB/s\n")

        self.state = 'COMMAND'

    def tick(self):
        if self.state == 'UPLOAD':
            self.tick_upload()
        elif self.state == 'DOWNLOAD':
            self.tick_download()


udp_sessions = {}


def cleanup_sessions():
    remove = []

    for addr, session in udp_sessions.items():
        if session.state == 'CLOSED':
            session.close()
            remove.append(addr)
            continue

        if session.expired():
            session.close()
            remove.append(addr)

    for addr in remove:
        del udp_sessions[addr]


def get_session(sock, addr):
    session = udp_sessions.get(addr)

    if session is not None:
        return session

    session = UDPSession(sock, addr)

    udp_sessions[addr] = session

    return session


def receive_ready_packets(sock):
    while True:
        try:
            data, addr = sock.recvfrom(UDP_BUFFER_SIZE)
        except BlockingIOError:
            break
        except OSError:
            break

        session = get_session(sock, addr)

        session.on_packet(data)


def tick_sessions():
    for session in list(udp_sessions.values()):
        session.tick()


def udp_server_loop(sock):
    receive_ready_packets(sock)
    tick_sessions()
    cleanup_sessions()
