using Workerd = import "/workerd/workerd.capnp";

const config :Workerd.Config = (
  services = [
    (name = "forward", worker = (
      compatibilityDate = "2026-11-04",
      modules = [(name = "forward.js", esModule = embed "salesko-forwarder.js")],
      bindings = [(name = "NATIVE", service = "native")],
    )),
    (name = "native", external = (address = "127.0.0.1:1", http = ())),
  ],
  sockets = [
    (name = "front", address = "127.0.0.1:0", http = (), service = "forward"),
  ],
);
