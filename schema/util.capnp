# Minimal build-time stub for sandstorm/util.capnp.
#
# The generated outbound HTTP bindings refer to `crate::util_capnp`, which this
# app aliases to the real `sandstorm::util_capnp` module at runtime. Keeping only
# ByteStream here avoids vendoring the whole Sandstorm util schema just to compile
# outbound-http-session.capnp.

@0xecd50d792c3d9992;

$import "/capnp/c++.capnp".namespace("sandstorm");

interface ByteStream @0xcd57387729cfe35f {
  write @0 (data :Data);
  done @1 ();
  expectSize @2 (size :UInt64);
}
