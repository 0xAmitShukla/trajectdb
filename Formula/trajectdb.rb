class Trajectdb < Formula
  desc "Single-binary Rust OLAP, Search, JSON, Vector, Trajectory & PostgreSQL CDC database (+ TrajectDB Studio)"
  homepage "https://future-agi.github.io/trajectdb/"
  # Install from a checkout:
  #   brew install --HEAD ./Formula/trajectdb.rb
  license "Apache-2.0"
  head "https://github.com/future-agi/trajectdb.git", branch: "main"

  depends_on "rust" => :build
  depends_on "python@3.12"

  def install
    system "cargo", "install", "--locked", "--path", ".", "--bin", "trajectdb", "--root", prefix
    pkgshare.install "Cargo.toml", "studio/server.py", "studio/index.html"
    (bin/"trajectdb-studio").write <<~EOS
      #!/usr/bin/env bash
      exec "#{Formula["python@3.12"].opt_bin}/python3" "#{pkgshare}/server.py" "$@"
    EOS
    chmod 0755, bin/"trajectdb-studio"
  end

  test do
    expected = (pkgshare/"Cargo.toml").read[/^version = "([^"]+)"/, 1]
    assert_equal "trajectdb #{expected}", shell_output("#{bin}/trajectdb --version").strip
    assert_match "trajectdb-studio", shell_output("#{bin}/trajectdb-studio --version")
  end
end
