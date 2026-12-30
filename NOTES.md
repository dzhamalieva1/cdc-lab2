# Notes

Team:Jamaliyeva Aziza,Bolat Aiym

**How to run my image:**

Build the Docker image using:
docker build -t lab2-node .

Start the three nodes using:
docker compose up -d

Check the containers using:
docker compose ps

**One design decision and why:**

We used vector clocks to track causal relationships
between events. We also used background threads and
retry mechanisms to handle temporary network failures.

For the Chandy-Lamport snapshot, we used FIFO queues
to preserve the order of transfers and markers.

**One bug I had, how I found it, and a link to
the commit that fixed it:**

We encountered an IndentationError in node.py.
We identified it using Python's py_compile command
and fixed the incorrect indentation.

Commit link: TO BE ADDED

**Manual testing results:**

We checked Lamport clocks, vector clocks, causal
delivery, replicated storage, network recovery,
and distributed snapshots.

The recorded total balance was 3000.
All three nodes completed the basic snapshot test.