# frozen_string_literal: true

# Holds SQLite's write lock on the database at +path+, on a connection of its
# own in a thread of the spec's (standing in for another process), until the
# block returns or releases it. +work+ runs while the lock is held.
module WriteLockHelpers
  def holding_write_lock(path, work: -> {})
    holder = Sequel.sqlite(path, timeout: 5000)
    holder.create_table?(:items) { String :name }
    locked = Thread::Queue.new
    release = Thread::Queue.new
    thread = Thread.new do
      holder.transaction(mode: :immediate) do
        holder[:items].insert(name: 'held')
        locked << true
        work.call
        release.pop(timeout: 5)
      end
    end
    locked.pop
    yield release
  ensure
    release << true
    thread.join
    holder.disconnect
  end
end
