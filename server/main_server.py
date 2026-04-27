#!/usr/bin/env python3
import argparse
import select
import socket

from common.config import *
from server.tcp_server import TCPClient
from server.udp_server import udp_server_loop


# ==========================================================
# args
# ==========================================================
def parse_args():
    parser = argparse.ArgumentParser(
        description='File Transfer Server (TCP + UDP)'
    )

    parser.add_argument(
        '--port',
        type=int,
        default=PORT,
        help='Server port'
    )

    return parser.parse_args()


# ==========================================================
# create sockets
# ==========================================================
def create_tcp_socket(port):
    sock = socket.socket(
        socket.AF_INET,
        socket.SOCK_STREAM
    )

    sock.setsockopt(
        socket.SOL_SOCKET,
        socket.SO_REUSEADDR,
        1
    )

    sock.bind(('0.0.0.0', port))
    sock.listen(16)

    sock.setblocking(False)

    return sock


def create_udp_socket(port):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 32 * 1024 * 1024)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 32 * 1024 * 1024)
    except Exception:
        pass

    sock.bind(('0.0.0.0', port))

    sock.setblocking(False)
        

    return sock


# ==========================================================
# select lists
# ==========================================================
def build_read_list(
    tcp_listen,
    udp_sock,
    tcp_clients
):
    sockets = [
        tcp_listen,
        udp_sock
    ]

    for client in tcp_clients:
        sockets.append(client.conn)

    return sockets


def build_write_list(
    tcp_clients
):
    sockets = []

    for client in tcp_clients:
        if client.wants_write():
            sockets.append(client.conn)

    return sockets


# ==========================================================
# tcp accept
# ==========================================================
def accept_tcp_client(
    tcp_listen,
    tcp_clients
):
    conn, addr = tcp_listen.accept()

    conn.setblocking(False)

    tcp_clients.append(
        TCPClient(conn, addr)
    )


# ==========================================================
# tcp process
# ==========================================================
def process_tcp_clients(
    tcp_clients,
    readable,
    writable
):
    for client in tcp_clients[:]:

        # ----------------------
        # read
        # ----------------------
        if client.conn in readable:
            ok = client.handle_input()

            if not ok:
                client.close()
                tcp_clients.remove(client)
                continue

        # ----------------------
        # write
        # ----------------------
        if (
            client in tcp_clients
            and client.conn in writable
        ):
            ok = client.handle_output()

            if not ok:
                client.close()
                tcp_clients.remove(client)


# ==========================================================
# udp process
# ==========================================================
def process_udp(
    udp_sock
):
    udp_server_loop(
        udp_sock
    )


# ==========================================================
# main loop
# ==========================================================
def run_server_loop(
    tcp_listen,
    udp_sock
):
    tcp_clients = []

    while True:
        read_list = build_read_list(
            tcp_listen,
            udp_sock,
            tcp_clients
        )

        write_list = build_write_list(
            tcp_clients
        )

        readable, writable, _ = select.select(
            read_list,
            write_list,
            [],
            0.02
        )

        # --------------------------------
        # new TCP connection
        # --------------------------------
        if tcp_listen in readable:
            accept_tcp_client(
                tcp_listen,
                tcp_clients
            )

        # --------------------------------
        # UDP packet
        # --------------------------------
        if udp_sock in readable:
            process_udp(
                udp_sock
            )

        # --------------------------------
        # TCP clients
        # --------------------------------
        process_tcp_clients(
            tcp_clients,
            readable,
            writable
        )


# ==========================================================
# main
# ==========================================================
def main():
    args = parse_args()

    tcp_listen = create_tcp_socket(
        args.port
    )

    udp_sock = create_udp_socket(
        args.port
    )

    print(
        f"[*] Server started on port "
        f"{args.port} (TCP + UDP)"
    )

    try:
        run_server_loop(
            tcp_listen,
            udp_sock
        )

    except KeyboardInterrupt:
        print("\n[!] Server stopped")

    finally:
        tcp_listen.close()
        udp_sock.close()


if __name__ == '__main__':
    main()