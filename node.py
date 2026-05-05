import Pyro5.api
import Pyro5.client
import threading
import time
import random
import hashlib
import socket
import sys
import concurrent.futures

Pyro5.config.COMMTIMEOUT = 0.5 


STATE_FOLLOWER = "FOLLOWER"
STATE_CANDIDATE = "CANDIDATE"
STATE_LEADER = "LEADER"

@Pyro5.api.expose
class Node:
    def __init__(self, node_id, port, num_nodes):
        self.id = node_id
        self.port = port
        self.num_nodes = num_nodes
        
        self.peers = []
        for p in range(9000, 9000 + num_nodes):
            if p != port:
                self.peers.append(f"PYRO:Node{p}@localhost:{p}")
                
        self.state = STATE_FOLLOWER
        self.term = 0
        self.vote = None
        
        # [{"term": int, "command": str, "hash": str}]
        self.log = [] 
        self.commit_id = -1
        
        self.next_id = {} 
        self.match_id = {}
        
        self.lock = threading.RLock()
        self.last_heartbeat = time.time()
        
        threading.Thread(target=self._election_timer, daemon=True).start()

    def _change_state(self, new_state):
        if self.state == new_state:
            return
        print(f'[{self.state}] -> changing state to {new_state}')
        self.state = new_state

    def _rolling_hash(self, prev_hash, new_log):
        content = str(prev_hash) + str(new_log)
        return hashlib.sha256(content.encode()).hexdigest()

    @property
    def _last_hash(self):
        if not self.log: return "0" 
        return self.log[-1]["hash"]

    @property
    def _last_log_id(self):
        return len(self.log) - 1

    @property
    def _last_log_term(self):
        if not self.log: return -1
        return self.log[-1]["term"]

    def debug(self):
        print("--------------------------------------------------")
        print(f"\n[{self.state}] Term: {self.term} | Commit id: {self.commit_id}")
        if not self.log:
            print(" EMPTY.")
        for i, entry in enumerate(self.log):
            status = " (COMMITTED)" if i <= self.commit_id else " (UNCOMMITTED)"
            print(f"  [{i}] Term: {entry['term']} | Log: {entry['log']} | Hash: {entry['hash'][:10]}... {status}")
        print("--------------------------------------------------")

    def get_status(self):
        return {"state": self.state, "id": self.id}

    def request_vote(self, cand_term, cand_id, last_log_id, last_log_term):
        with self.lock:
            if cand_term < self.term:
                return self.term, False

            if cand_term > self.term:
                self.term = cand_term
                self._change_state(STATE_FOLLOWER)
                self.vote = None

            last_term = self._last_log_term
            log_valid = (last_log_term > last_term) or (last_log_term == last_term and last_log_id >= self._last_log_id)

            if (self.vote is None or self.vote == cand_id) and log_valid:
                self.vote = cand_id
                self.last_heartbeat = time.time()
                return self.term, True
            
            return self.term, False

    def append_entries(self, leader_term, prev_log_id, prev_log_hash, entries, leader_commit):
        with self.lock:
            if leader_term < self.term:
                return self.term, False

            self.term = leader_term
            self._change_state(STATE_FOLLOWER)
            self.last_heartbeat = time.time()

            # log len + hash check
            if prev_log_id >= len(self.log):
                return self.term, False
            if prev_log_id >= 0:
                if self.log[prev_log_id]["hash"] != prev_log_hash:
                    return self.term, False

            changed = False
            if entries:
                self.log = self.log[:prev_log_id + 1]
                for entry in entries:
                    self.log.append(entry)
                changed = True

            if leader_commit > self.commit_id:
                commit = min(leader_commit, len(self.log)-1)
                if commit > self.commit_id:
                    self.commit_id = commit
                    changed = True

            if changed:
                self.debug()

            return self.term, True

    def add_client_log(self, log):
        with self.lock:
            if self.state != STATE_LEADER:
                return {"success": False, "error": "Not the leader"}

            hash = self._rolling_hash(self._last_hash, log)
            self.log.append({"term": self.term, "log": log, "hash": hash})
                        
            self.debug()
            return {"success": True, "message": "Log added"}

    def _election_timer(self):
        while True:
            timeout = random.uniform(1.5, 3.0)
            time.sleep(0.1)
            
            election_timeout = False
            with self.lock:
                elapsed = time.time() - self.last_heartbeat
                if self.state != STATE_LEADER and elapsed > timeout:
                    election_timeout = True
                    
            if election_timeout:
                self._start_election()

    def _start_election(self):
        with self.lock:
            self._change_state(STATE_CANDIDATE)
            self.term += 1
            self.vote = self.id
            self.last_heartbeat = time.time()
            
            term = self.term
            last_id = self._last_log_id
            last_term = self._last_log_term
            print(f"\n[!] Timeout. Starting election for Term {term}...")
            
        votes = 1
        for peer in self.peers:
            try:
                with Pyro5.client.Proxy(peer) as proxy:
                    t, granted = proxy.request_vote(term, self.id, last_id, last_term)
                    if granted:
                        votes += 1
            except Exception:
                pass
                
        with self.lock:
            if votes > self.num_nodes // 2 and self.state == STATE_CANDIDATE:
                print(f"[!] Won election for Term {self.term}")
                self._change_state(STATE_LEADER)
                self.next_id = {p: len(self.log) for p in self.peers}
                self.match_id = {p: -1 for p in self.peers}

                try:
                    ns = Pyro5.api.locate_ns()
                    ns.register("Leader", f"PYRO:{self.id}@localhost:{self.port}")
                    print("[+] Registered as 'Leader' in Name Server")
                except Exception as e:
                    print(f"[-] Name Server not found: {e}")

                threading.Thread(target=self._heartbeat_loop, daemon=True).start()

    
    def _heartbeat_loop(self):
        while True:
            with self.lock:
                if self.state != STATE_LEADER:
                    break
                term = self.term
                commit_id = self.commit_id
                log_copy = list(self.log)
                next_id_copy = dict(self.next_id)

            def send_to_peer(peer_uri):
                if random.randint(1, 100) <= 50:
                    print(f"[CONSISTENCY_TEST] simulating package loss to {peer_uri}")
                    return peer_uri, False, None, None
                ni = next_id_copy[peer_uri]
                prev_id = ni-1
                prev_hash = log_copy[prev_id]["hash"] if prev_id >= 0 else "0"
                entries_to_send = log_copy[ni:]

                try:
                    with Pyro5.client.Proxy(peer_uri) as proxy:
                        t, success = proxy.append_entries(term, prev_id, prev_hash, entries_to_send, commit_id)
                    return peer_uri, True, t, success
                except Exception:
                    return peer_uri, False, None, None

            results = []
            with concurrent.futures.ThreadPoolExecutor(max_workers=len(self.peers)) as executor:
                futures = [executor.submit(send_to_peer, p) for p in self.peers]
                
                for future in concurrent.futures.as_completed(futures):
                    results.append(future.result())

            with self.lock:
                for peer_uri, ok, t, success in results:
                    if not ok:
                        continue

                    if success:
                        self.next_id[peer_uri] = len(log_copy)
                        self.match_id[peer_uri] = len(log_copy)-1
                    else:
                        if t > self.term:
                            self.term = t
                            self.state = STATE_FOLLOWER
                            break 
                        else:
                            self.next_id[peer_uri] = max(0, self.next_id[peer_uri] - 1)

                for i in range(len(self.log)-1, self.commit_id, -1):
                    if self.log[i]["term"] == self.term:
                        match_count = 1
                        for p in self.peers:
                            if self.match_id.get(p, -1) >= i:
                                match_count += 1
                                
                        if match_count > self.num_nodes // 2:
                            self.commit_id = i
                            self.debug()
                            break
            
            time.sleep(0.5)


if __name__ == "__main__":
    N_NODES = 4 
    
    port = None
    ok = False
    
    for p in range(9000, 9000 + N_NODES):
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.bind(("localhost", p))
            port = p
            ok = True
            break
        except OSError:
            continue
            
    if not ok:
        print(f"Error: All {N_NODES} ports (9000-{9000+N_NODES-1}) are already taken.")
        sys.exit(1)

    id = f"Node{port}"
    node = Node(id, port, N_NODES)
    daemon = Pyro5.api.Daemon(host="localhost", port=port)
    uri = daemon.register(node, id)
    
    print(f"======================================================")
    print(f" Node Started: {id}")
    print(f" Bound to URI: {uri}")
    print(f"======================================================\n")
    
    daemon.requestLoop()