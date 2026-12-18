# shellcheck shell=bash
# start_cassandra.sh / stop_cassandra.sh 的公共函数，不单独执行。兼容 bash 3.2。

cass_log() {
	echo "[cassandra] $*"
}

cass_err() {
	echo "[cassandra] 错误: $*" >&2
}

cass_trim() {
	local s=$1
	s=${s#"${s%%[![:space:]]*}"}
	s=${s%"${s##*[![:space:]]}"}
	printf '%s' "$s"
}

# 读 massdb-cassandra.conf，设置 LOG_DIR 与 JMX_EXPORTER_PORT；未知键和重复键报错。
cass_read_conf() {
	LOG_DIR=$CASSANDRA_HOME/logs
	JMX_EXPORTER_PORT=7070
	[ -f "$CONF" ] || return 0
	local line key value n=0 seen=" "
	while IFS= read -r line || [ -n "$line" ]; do
		n=$((n + 1))
		line=$(cass_trim "${line%$'\r'}")
		case $line in
		'' | '#'*) continue ;;
		*=*) ;;
		*)
			cass_err "$CONF 第 $n 行不是 key = value 格式: $line"
			return 1
			;;
		esac
		key=$(cass_trim "${line%%=*}")
		value=$(cass_trim "${line#*=}")
		case $seen in
		*" $key "*)
			cass_err "$CONF 第 $n 行重复设置了 $key"
			return 1
			;;
		esac
		seen="$seen$key "
		case $key in
		log_dir) [ -n "$value" ] && LOG_DIR=$value ;;
		jmx_exporter_port)
			case $value in
			'' | *[!0-9]*)
				cass_err "$CONF 第 $n 行 jmx_exporter_port 不是端口号: $value"
				return 1
				;;
			esac
			local stripped=${value#"${value%%[!0]*}"}
			if [ "${#stripped}" -gt 5 ] || [ "$((10#${stripped:-0}))" -gt 65535 ]; then
				cass_err "$CONF 第 $n 行 jmx_exporter_port 超出端口范围 (0-65535): $value"
				return 1
			fi
			JMX_EXPORTER_PORT=$((10#${stripped:-0}))
			;;
		*)
			cass_err "$CONF 第 $n 行是未知的键: $key"
			return 1
			;;
		esac
	done <"$CONF"
}

cass_alive() {
	local stat
	stat=$(ps -o stat= -p "$1" 2>/dev/null) || return 1
	case $(cass_trim "$stat") in
	'' | Z*) return 1 ;;
	esac
}

# 进程是 CassandraDaemon（识别 pid 被复用的残留 pid 文件）。读 /proc/<pid>/cmdline，
# 没有 /proc 时用 ps -ww（Cassandra 的命令行很长，主类在最后）。
cass_is_ours() {
	local args
	if [ -r "/proc/$1/cmdline" ]; then
		args=$(tr '\0' ' ' <"/proc/$1/cmdline")
	else
		args=$(ps -ww -o args= -p "$1" 2>/dev/null) || return 1
	fi
	case $args in
	*org.apache.cassandra.service.CassandraDaemon*) return 0 ;;
	esac
	return 1
}

cass_pid_from_file() {
	local pid
	[ -f "$PID_FILE" ] || return 1
	IFS= read -r pid <"$PID_FILE" || [ -n "$pid" ] || return 1
	pid=$(cass_trim "$pid")
	case $pid in
	'' | *[!0-9]*) return 1 ;;
	esac
	printf '%s' "$pid"
}

cass_write_pid() {
	local tmp="$PID_FILE.tmp.$$"
	if echo "$1" >"$tmp" && mv -f "$tmp" "$PID_FILE"; then
		return 0
	fi
	rm -f "$tmp"
	return 1
}

cass_rm_pid_if() {
	local cur
	cur=$(cass_pid_from_file 2>/dev/null) || return 0
	if [ "$cur" = "$1" ]; then
		rm -f "$PID_FILE"
	fi
	return 0
}

CASS_LOCK_HELD=0

cass_write_dir_pid() {
	local dir=$1 tmp="$1/.pid.$$"
	if echo "$$" >"$tmp" 2>/dev/null && mv -f "$tmp" "$dir/pid" 2>/dev/null; then
		return 0
	fi
	rm -f "$tmp" 2>/dev/null || true
	return 1
}

cass_read_dir_pid_wait() {
	local dir=$1 grace=$2 holder waited=0 max_ticks=$((grace * 10))
	[ "$max_ticks" -ge 1 ] || max_ticks=1
	holder=$(cat "$dir/pid" 2>/dev/null || true)
	holder=$(cass_trim "$holder")
	while [ -z "$holder" ] && [ -d "$dir" ] && [ "$waited" -lt "$max_ticks" ]; do
		sleep 0.1
		waited=$((waited + 1))
		holder=$(cat "$dir/pid" 2>/dev/null || true)
		holder=$(cass_trim "$holder")
	done
	printf '%s' "$holder"
}

cass_release_dir_if_ours() {
	local dir=$1 holder
	holder=$(cat "$dir/pid" 2>/dev/null || true)
	holder=$(cass_trim "$holder")
	if [ "$holder" = "$$" ]; then
		rm -f "$dir/pid" 2>/dev/null || true
		rmdir "$dir" 2>/dev/null || true
	fi
}

cass_acquire_reclaim() {
	local reclaim_dir=$1 grace=$2 sweep_dir="${1}.sweep" rholder sholder
	if mkdir "$reclaim_dir" 2>/dev/null; then
		if cass_write_dir_pid "$reclaim_dir" && [ "$(cass_trim "$(cat "$reclaim_dir/pid" 2>/dev/null || true)")" = "$$" ]; then
			return 0
		fi
		cass_release_dir_if_ours "$reclaim_dir"
		return 1
	fi
	rholder=$(cass_read_dir_pid_wait "$reclaim_dir" "$grace")
	if [ -n "$rholder" ] && cass_alive "$rholder"; then
		return 1
	fi
	if ! mkdir "$sweep_dir" 2>/dev/null; then
		sholder=$(cass_read_dir_pid_wait "$sweep_dir" "$grace")
		if [ -n "$sholder" ] && cass_alive "$sholder"; then
			return 1
		fi
		rm -rf "$sweep_dir" 2>/dev/null || true
		mkdir "$sweep_dir" 2>/dev/null || return 1
	fi
	cass_write_dir_pid "$sweep_dir" || true
	rholder=$(cass_read_dir_pid_wait "$reclaim_dir" "$grace")
	if [ -z "$rholder" ] || ! cass_alive "$rholder"; then
		rm -rf "$reclaim_dir" 2>/dev/null || true
		if mkdir "$reclaim_dir" 2>/dev/null; then
			if cass_write_dir_pid "$reclaim_dir" && [ "$(cass_trim "$(cat "$reclaim_dir/pid" 2>/dev/null || true)")" = "$$" ]; then
				cass_release_dir_if_ours "$sweep_dir"
				return 0
			fi
			cass_release_dir_if_ours "$reclaim_dir"
		fi
	fi
	cass_release_dir_if_ours "$sweep_dir"
	return 1
}

cass_lock() {
	local lock_dir="$CASSANDRA_HOME/bin/.cassandra.lock" reclaim_dir="$CASSANDRA_HOME/bin/.cassandra.lock.reclaim"
	local holder grace="${LOCK_EMPTY_GRACE_SECONDS:-2}"
	if mkdir "$lock_dir" 2>/dev/null; then
		if cass_write_dir_pid "$lock_dir" && [ "$(cass_trim "$(cat "$lock_dir/pid" 2>/dev/null || true)")" = "$$" ]; then
			CASS_LOCK_HELD=1
			return 0
		fi
		cass_release_dir_if_ours "$lock_dir"
	fi
	holder=$(cass_read_dir_pid_wait "$lock_dir" "$grace")
	if [ -n "$holder" ] && cass_alive "$holder"; then
		cass_err "另一个启停操作正在进行（锁目录 ${lock_dir}，pid ${holder}）"
		return 1
	fi
	if cass_acquire_reclaim "$reclaim_dir" "$grace"; then
		holder=$(cass_read_dir_pid_wait "$lock_dir" "$grace")
		if [ "$(cass_trim "$(cat "$reclaim_dir/pid" 2>/dev/null || true)")" = "$$" ] && { [ -z "$holder" ] || ! cass_alive "$holder"; }; then
			rm -rf "$lock_dir"
			if mkdir "$lock_dir" 2>/dev/null; then
				if cass_write_dir_pid "$lock_dir" && [ "$(cass_trim "$(cat "$lock_dir/pid" 2>/dev/null || true)")" = "$$" ]; then
					CASS_LOCK_HELD=1
					cass_release_dir_if_ours "$reclaim_dir"
					return 0
				fi
				cass_release_dir_if_ours "$lock_dir"
			fi
		fi
		cass_release_dir_if_ours "$reclaim_dir"
	fi
	cass_err "另一个启停操作正在进行（锁目录 ${lock_dir}）"
	return 1
}

cass_unlock() {
	local lock_dir="$CASSANDRA_HOME/bin/.cassandra.lock"
	[ "${CASS_LOCK_HELD:-0}" = 1 ] || return 0
	CASS_LOCK_HELD=0
	cass_release_dir_if_ours "$lock_dir"
}
