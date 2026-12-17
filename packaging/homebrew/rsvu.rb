class Rsvu < Formula
  desc "Rust-powered local coding memory for AI agents"
  homepage "https://github.com/Drswith/rsvu"
  version "{{VERSION}}"
  license "MIT"

  on_macos do
    if Hardware::CPU.arm?
      url "https://github.com/Drswith/rsvu/releases/download/v#{version}/rsvu-#{version}-aarch64-apple-darwin.tar.gz"
      sha256 "{{SHA256_ARM64}}"
    end
  end

  def install
    bin.install "rsvu"
  end

  def caveats
    <<~EOS
      Run diagnostics before setup:
        rsvu doctor

      Preview or apply one-command migration from deja vu (keeps legacy storage untouched):
        rsvu setup --from-deja --dry-run
        rsvu setup --from-deja
    EOS
  end

  test do
    system bin/"rsvu", "self-check", "--db", testpath/"test.db", "--verify-nomem-guard"
  end
end
