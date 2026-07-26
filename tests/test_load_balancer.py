import pytest
import asyncio
from src.load_balancer import Server, LoadBalancer, handle_request

def test_server_initial_state():
    server = Server("Test-Server", capacity=10)
    assert server.id == "Test-Server"
    assert server.capacity == 10
    assert server.active_connections == 0
    assert server.cpu_load == 0.0
    assert not server.is_at_capacity()

def test_server_add_remove_connections(caplog):
    server = Server("Test-Server", capacity=5)

    # Add 4 connections (80% load)
    for _ in range(4):
        server.add_connection()

    assert server.active_connections == 4
    assert server.cpu_load == 80.0
    # Verify ALERT was logged
    alerts = [record for record in caplog.records if "[ALERT]" in record.message]
    assert len(alerts) > 0
    assert "approaching 100% CPU load" in alerts[0].message

    # Test capacity limit
    server.add_connection() # 5th connection, 100% load
    assert server.is_at_capacity()

    with pytest.raises(RuntimeError):
        server.add_connection()

    # Remove connection
    server.remove_connection()
    assert server.active_connections == 4
    assert not server.is_at_capacity()

def test_least_connections_routing():
    server_a = Server("Server-A", capacity=10)
    server_b = Server("Server-B", capacity=10)
    server_c = Server("Server-C", capacity=10)

    # Initial: all have 0 connections. Select the first available.
    lb = LoadBalancer([server_a, server_b, server_c])

    best = lb.get_available_server_with_least_connections()
    assert best == server_a

    server_a.add_connection() # A: 1, B: 0, C: 0
    best = lb.get_available_server_with_least_connections()
    assert best == server_b

    server_b.add_connection() # A: 1, B: 1, C: 0
    best = lb.get_available_server_with_least_connections()
    assert best == server_c

    server_c.add_connection() # A: 1, B: 1, C: 1
    best = lb.get_available_server_with_least_connections()
    assert best == server_a

@pytest.mark.asyncio
async def test_route_request_queueing():
    server_a = Server("Server-A", capacity=1)
    lb = LoadBalancer([server_a])

    # Grab the only capacity unit
    routed_server = await lb.route_request(1)
    assert routed_server == server_a
    assert server_a.is_at_capacity()

    # Try routing another request. Since Server-A is at capacity, it should block/queue.
    # We can run route_request in a background task and then release the connection
    # to see if it unblocks and routes successfully.
    route_task = asyncio.create_task(lb.route_request(2))

    # Give the task a tiny moment to run and start queueing
    await asyncio.sleep(0.05)
    assert not route_task.done()

    # Free the capacity on Server-A
    server_a.remove_connection()

    # The queueing task should now complete
    routed_server_2 = await route_task
    assert routed_server_2 == server_a
    assert server_a.active_connections == 1
