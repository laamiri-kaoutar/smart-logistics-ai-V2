import asyncio
import websockets
import socket
import json

# Use container names inside Docker network
WS_URI = "ws://fastapi:8000/ws"
TCP_HOST = "0.0.0.0"
TCP_PORT = 9000

async def ws_to_tcp():
    # TCP server for Spark
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.bind((TCP_HOST, TCP_PORT))
    server.listen(1)
    print(f"TCP Bridge listening on {TCP_HOST}:{TCP_PORT}")

    # Accepte une connexion (attend que Spark se connecte)
    conn, addr = server.accept()
    print("Spark connected to TCP bridge:", addr)

    # WebSocket connection to FastAPI
    async with websockets.connect(WS_URI) as ws:
        print("Connected to WebSocket:", WS_URI)

        while True:
            try:
                data = await ws.recv()
                print("Received from WS:", data)
                # Envoie à Spark
                conn.sendall((data + "\n").encode())
                print("Sent to Spark through TCP socket")
            except websockets.exceptions.ConnectionClosed:
                print("WebSocket connection closed by FastAPI.")
                break
            except BrokenPipeError:
                # CORRECTION : Gère le crash du conteneur Spark
                print("BrokenPipeError: Spark container disconnected. Closing bridge.")
                break
            except Exception as e:
                print(f"An unexpected error occurred in bridge loop: {e}")
                break

if __name__ == "__main__":
    try:
        asyncio.run(ws_to_tcp())
    except Exception as e:
        print(f"Bridge exited: {e}")