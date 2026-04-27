#!/usr/bin/env python3
import argparse
import select
import socket

from common.config import PORT
from server.tcp_server import TCPClient
from server.udp_server import udp_server_loop


# ==========================================================
# args
# ==========================================================
def parse_args():
    parser = argparse.ArgumentParser(
        description='Сервер передачи файлов (TCP + UDP)'
    )

    parser.add_argument(
        '--port',
        type=int,
        default=PORT,
        help='Порт сервера'
    )

    return parser.parse_args()


# ==========================================================
# TCP
# ==========================================================
def create_tcp_socket(port):
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)

    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    sock.bind(('0.0.0.0', port))
    sock.listen(16)

    sock.setblocking(False)

    return sock


# ==========================================================
# UDP
# ==========================================================
def create_udp_socket(port):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    sock.bind(('0.0.0.0', port))
    sock.setblocking(False)

    return sock


# ==========================================================
# build select lists
# ==========================================================
def build_read_list(tcp_listen, udp_sock, tcp_clients):
    sockets = [tcp_listen, udp_sock]

    for client in tcp_clients:
        sockets.append(client.conn)

    return sockets


def build_write_list(tcp_clients):
    sockets = []

    for client in tcp_clients:
        if client.wants_write():
            sockets.append(client.conn)

    return sockets


# ==========================================================
# accept tcp
# ==========================================================
def accept_tcp_client(tcp_listen, tcp_clients):
    conn, addr = tcp_listen.accept()

    conn.setblocking(False)

    tcp_clients.append(TCPClient(conn, addr))


# ==========================================================
# tcp read/write
# ==========================================================
def process_tcp_clients(tcp_clients, readable, writable):
    for client in tcp_clients[:]:

        if client.conn in readable:
            ok = client.handle_input()

            if not ok:
                client.close()
                tcp_clients.remove(client)
                continue

        if client in tcp_clients and client.conn in writable:
            ok = client.handle_output()

            if not ok:
                client.close()
                tcp_clients.remove(client)


# ==========================================================
# udp
# ==========================================================
def process_udp(
    udp_sock,
    udp_current_client,
    udp_handler
):
    udp_current_client, udp_handler, _ = udp_server_loop(
        udp_sock,
        udp_current_client,
        udp_handler,
        False
    )

    return udp_current_client, udp_handler


# ==========================================================
# main loop
# ==========================================================
def run_server_loop(tcp_listen, udp_sock):
    tcp_clients = []

    udp_current_client = None
    udp_handler = None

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
            0.05
        )

        # ----------------------------------
        # new tcp connection
        # ----------------------------------
        if tcp_listen in readable:
            accept_tcp_client(
                tcp_listen,
                tcp_clients
            )

        # ----------------------------------
        # udp packet
        # ----------------------------------
        if udp_sock in readable:
            udp_current_client, udp_handler = process_udp(
                udp_sock,
                udp_current_client,
                udp_handler
            )

        # ----------------------------------
        # tcp clients
        # ----------------------------------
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

    tcp_listen = create_tcp_socket(args.port)
    udp_sock = create_udp_socket(args.port)

    print(
        f"[*] Server listening on port {args.port} "
        f"(TCP + UDP)"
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