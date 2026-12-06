class AgentTodoWorker < Formula
  desc "AgentTodo worker daemon launcher managed via Homebrew services"
  homepage "https://github.com/ningzio/agent-todo"
  url "https://github.com/ningzio/agent-todo.git", branch: "main"
  version "0.1.0"

  def install
    bin.install "deploy/agent-todo-worker-run"
  end

  service do
    run [opt_bin/"agent-todo-worker-run"]
    keep_alive true
    environment_variables PATH: "#{HOMEBREW_PREFIX}/bin:/usr/local/bin:/usr/bin:/bin"
    log_path var/"log/agent-todo-worker.log"
    error_log_path var/"log/agent-todo-worker.err.log"
  end

  def caveats
    <<~EOS
      Before starting the service, ensure these files exist:
        ~/.config/agent-todo/worker.toml
        ~/.config/agent-todo/worker.env (WORKER_TOKEN, AGENT_MCP_TOKEN)

      Manage the daemon with:
        brew services start agent-todo-worker
        brew services restart agent-todo-worker
        brew services stop agent-todo-worker
    EOS
  end

  test do
    assert_predicate bin/"agent-todo-worker-run", :executable?
  end
end
