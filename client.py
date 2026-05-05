import Pyro5.api, Pyro5.client

Pyro5.config.COMMTIMEOUT = 1.0 

def find_leader():
    try:
        ns = Pyro5.api.locate_ns()
        uri = ns.lookup("Leader")
        return uri
    except Exception:
        print("[-] Leader not registered in Name Server yet.")
        return None

if __name__ == "__main__":
    while True:
        op = input("Options:\n1.Add Log\n2.Quit\n")
        if (op == '2'):
            break
        if (op != '1'):
            print('InvalidOption')
            continue
        
        log = input("Enter log: ")
            
        leader_uri = find_leader()
        if not leader_uri:
            continue

        print(f'Found leader at {leader_uri}')
            
        try:
            with Pyro5.client.Proxy(leader_uri) as leader:
                response = leader.add_client_log(log)
                if response.get("success"):
                    print(f"Success! {response['message']}")
                else:
                    print(f"Failed. {response.get('error')}.")
        except Exception as e:
            print(f"Error: Failed to communicate with leader: {e}")