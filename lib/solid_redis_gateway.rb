# frozen_string_literal: true

# Sidecar gateway: exposes the Ruby `solid-redis` gem to Node.js and Python over
# a Unix socket. Wire protocol: one JSON object per line, one JSON reply per
# request.
#
#   {"command": "RPOP", "args": ["queue"]}              -> {"status": "OK", "data": ...}
#   {"pipeline": [["SET", "k", "v"], ["GET", "k"]]}      -> {"status": "OK", "data": [...]}
#   failure                                              -> {"status": "ERROR", "error": {"class": ..., "message": ...}}
#
# `"idempotent": true`, next to "command", also in a pipeline: the command may
# run twice, so SolidRedis sends it again when its reply is lost. Without it, the
# error of a write whose reply is lost has `"outcome_unknown": true`: Redis may
# have run it.
#
# JSON only carries text. An argument {"base64": ...} stands for any bytes. With
# `"exact": true`, a string of the reply that is not valid UTF-8 comes back in the
# same form; without it, its bad bytes are replaced.
#
# Every accepted socket connection owns one dedicated SolidRedis::Client, so
# requests of one connection are strictly ordered and connections are parallel.

require "socket"
require "json"
require "optparse"
gem "solid-redis", "~> 2.0"
require "solid_redis"

MAX_LINE_BYTES = 64 * 1024 * 1024

options = {}
OptionParser.new do |parser|
  parser.on("--socket PATH") { |value| options[:socket] = value }
  parser.on("--redis-url URL") { |value| options[:redis_url] = value }
end.parse!

socket_path = options.fetch(:socket)
redis_config = SolidRedis.config(url: options.fetch(:redis_url, "redis://127.0.0.1:6379/0"))

def text(value, exact)
  case value
  when String
    value = value.dup.force_encoding(Encoding::UTF_8)
    if value.valid_encoding? then value
    elsif exact then {"base64" => [value].pack("m0")}
    else value.scrub
    end
  when Array then value.map { |item| text(item, exact) }
  when Hash then value.to_h { |key, item| [text(key, false), text(item, exact)] }
  when Float then value.finite? ? value : value.to_s
  when StandardError then text(value.message, false)
  else value
  end
end

def command_of(entry)
  list = entry.is_a?(Hash) ? [entry.fetch("command"), *Array(entry["args"])] : Array(entry)
  raise ArgumentError, "empty command" if list.empty?

  list.map { |value| value.is_a?(Hash) ? bytes(value) : value.to_s }
end

# Labelled as text: SolidRedis cannot mix binary strings and accents in a command.
def bytes(value)
  value.fetch("base64").unpack1("m").force_encoding(Encoding::UTF_8)
end

def run(target, entry)
  idempotent = entry.is_a?(Hash) && entry["idempotent"]
  idempotent ? target.idempotent_call_v(command_of(entry)) : target.call_v(command_of(entry))
end

def execute(client, request)
  return run(client, request) unless request.key?("pipeline")

  entries = request.fetch("pipeline")
  client.pipelined { |pipeline| entries.each { |entry| run(pipeline, entry) } }
end

def reply(socket, payload)
  socket.write(JSON.generate(payload) << "\n")
end

def error_payload(error)
  details = {"class" => error.class.name.to_s.split("::").last, "message" => text(error.message.to_s, false)}
  details["outcome_unknown"] = true if error.is_a?(SolidRedis::Error) && error.outcome_unknown?
  {"status" => "ERROR", "error" => details}
end

# The message of the parser would quote the request.
def parse(line)
  JSON.parse(line)
rescue JSON::ParserError
  raise ArgumentError, "the request is not valid JSON"
end

def serve(socket, redis_config)
  client = redis_config.new_client
  while (line = socket.gets("\n", MAX_LINE_BYTES))
    # Not a complete request: nothing more is read from this connection.
    unless line.end_with?("\n")
      reply(socket, error_payload(ArgumentError.new("the request is larger than #{MAX_LINE_BYTES} bytes")))
      break
    end

    begin
      request = parse(line)
      reply(socket, {"status" => "OK", "data" => text(execute(client, request), request["exact"])})
    rescue ArgumentError, KeyError, SolidRedis::Error => error
      reply(socket, error_payload(error))
    end
  end
rescue IOError, SystemCallError
  nil
ensure
  client&.close
  socket.close unless socket.closed?
end

File.unlink(socket_path) if File.exist?(socket_path)
previous_umask = File.umask(0o177)
server = UNIXServer.new(socket_path)
File.umask(previous_umask)
File.chmod(0o600, socket_path)

# The owning process holds our stdin; its death (EOF) stops the gateway.
Thread.new do
  $stdin.read
  server.close unless server.closed?
  File.unlink(socket_path) if File.exist?(socket_path)
  exit!(0)
end

# These signals can reach all the processes of a server at once (systemd, Heroku, a
# terminal). The owner still needs Redis then, to finish its jobs: it decides when
# this process ends, see above.
%w[INT TERM HUP TSTP].each { |name| trap(name, "IGNORE") }

$stdout.puts("READY")
$stdout.flush

loop do
  connection = server.accept
  Thread.new(connection) { |socket| serve(socket, redis_config) }
rescue IOError, Errno::EBADF
  break
end
