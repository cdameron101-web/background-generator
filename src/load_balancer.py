import logging
import asyncio
import random
from typing import List, Optional

# Configure logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

class Server:
    def __init__(self, server_id: str, capacity: int = 15):
        """
        Initialize the Server with an ID and concurrent connection capacity.
        """
        self.id = server_id
        self.capacity = capacity
        self.active_connections = 0

    @property
    def cpu_load(self) -> float:
        """
        Calculate the dynamic CPU load based on active connections relative to capacity.
        """
        if self.capacity <= 0:
            return 0.0
        return (self.active_connections / self.capacity) * 100.0

    def is_at_capacity(self) -> bool:
        """
        Check if the server is at 100% capacity limit.
        """
        return self.active_connections >= self.capacity

    def add_connection(self) -> None:
        """
        Add an active connection to the server and trigger alerts if approaching 100% CPU load.
        """
        if self.is_at_capacity():
            raise RuntimeError(f"Server {self.id} is already at full capacity ({self.capacity}).")

        self.active_connections += 1

        # Alert if approaching 100% CPU load (e.g., >= 80%)
        load = self.cpu_load
        if load >= 80.0:
            logging.warning(f"[ALERT] {self.id} is approaching 100% CPU load! Current CPU Load: {load:.1f}% (Connections: {self.active_connections}/{self.capacity})")

    def remove_connection(self) -> None:
        """
        Remove an active connection from the server.
        """
        if self.active_connections > 0:
            self.active_connections -= 1
        else:
            logging.warning(f"Server {self.id} has no active connections to remove.")


class LoadBalancer:
    def __init__(self, servers: List[Server]):
        """
        Initialize the Load Balancer with a list of backend servers.
        """
        self.servers = servers
        self._lock = asyncio.Lock()  # Protect concurrency checks and scheduling

    def get_available_server_with_least_connections(self) -> Optional[Server]:
        """
        Identify and return the server with the fewest active connections that is not at full capacity.
        Returns None if all servers are fully loaded.
        """
        eligible_servers = [s for s in self.servers if not s.is_at_capacity()]
        if not eligible_servers:
            return None
        # Select the server with the minimum number of active connections
        # In case of ties, select the first one
        return min(eligible_servers, key=lambda s: s.active_connections)

    async def route_request(self, request_id: int) -> Server:
        """
        Route an incoming request using the Least Connections algorithm.
        If all servers are at full capacity, wait (queue) until a server becomes available.
        """
        while True:
            async with self._lock:
                server = self.get_available_server_with_least_connections()
                if server is not None:
                    logging.info(f"Routing request {request_id} to {server.id} (Active connections: {server.active_connections})")
                    server.add_connection()
                    return server

            # If all servers are full, print a message and wait a brief period before retrying
            logging.info(f"Request {request_id} queued. All servers are at full capacity. Waiting...")
            await asyncio.sleep(0.1)


async def handle_request(request_id: int, load_balancer: LoadBalancer) -> None:
    """
    Handle a single request by routing it, simulating processing, and releasing the connection.
    """
    # Random processing time between 0.1 and 1.5 seconds
    processing_time = random.uniform(0.1, 1.5)

    server = await load_balancer.route_request(request_id)
    try:
        # Simulate request processing
        await asyncio.sleep(processing_time)
    finally:
        # Release the connection
        server.remove_connection()
        logging.info(f"Finished request {request_id} on {server.id} (Active connections left: {server.active_connections}, CPU Load: {server.cpu_load:.1f}%)")


async def run_simulation():
    """
    Sets up 3 backend servers, a Load Balancer, and generates 50 concurrent requests.
    """
    logging.info("Starting Load Balancer simulation...")

    # 3 Backend servers with a capacity limit of 15 connections each
    # Total capacity = 45. 50 concurrent requests should trigger wait queues/alerts.
    servers = [
        Server("Server-A", capacity=15),
        Server("Server-B", capacity=15),
        Server("Server-C", capacity=15),
    ]

    load_balancer = LoadBalancer(servers)

    # Generate 50 concurrent requests
    tasks = [handle_request(i + 1, load_balancer) for i in range(50)]

    # Run them concurrently
    await asyncio.gather(*tasks)

    logging.info("Simulation completed successfully.")

if __name__ == "__main__":
    asyncio.run(run_simulation())
