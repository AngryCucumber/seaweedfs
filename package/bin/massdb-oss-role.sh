# shellcheck shell=bash
# MassDB OSS 角色启停的公共逻辑，由 <角色>/bin/start_<角色>.sh、stop_<角色>.sh 引用，不单独执行。
# 引用前由角色脚本设置：
#   ROLE              角色名，同时是 oss 子命令：master / volume / filer / s3
#   REQUIRED_DIRS     （启动）必须在 <角色>.conf 里设置、且目录已存在的键，空格分隔，如 "mdir"
#   STOP_TIMEOUT      （停止）等待进程退出的秒数，环境变量可覆盖
#
# 安装包布局（package/README.md）：
#   <包根>/bin/oss                   MassDB OSS 二进制（技术来源 SeaweedFS）
#   <包根>/<角色>/conf/<角色>.conf    启动参数，一行一个 key = value
#   <包根>/<角色>/conf/*.toml         toml 配置；WEED_CONFIG_DIR 和 -config_dir 都指向这里
#   <包根>/<角色>/bin/<角色>.pid      进程号
#   <logdir>/<角色>.out               --daemon 时的标准输出与标准错误
#
# 兼容 bash 3.2（macOS 自带），不用关联数组。

MASSDB_OSS_HOME=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
ROLE_HOME=$MASSDB_OSS_HOME/$ROLE
ROLE_BIN=$ROLE_HOME/bin
ROLE_CONF_DIR=$ROLE_HOME/conf
ROLE_CONF=$ROLE_CONF_DIR/$ROLE.conf
PID_FILE=$ROLE_BIN/$ROLE.pid
LOCK_DIR=$ROLE_BIN/.$ROLE.lock
OSS_BIN=$MASSDB_OSS_HOME/bin/oss

# oss 的全局参数（glog 与 -config_dir），必须写在子命令之前
WEED_GLOBAL_KEYS=" logdir v vmodule logtostderr alsologtostderr stderrthreshold log_backtrace_at config_dir "
WEED_GLOBAL_VALUE_KEYS=" logdir v vmodule stderrthreshold log_backtrace_at config_dir "
WEED_STRICT_GLOBAL_KEYS=" logdir vmodule logtostderr alsologtostderr stderrthreshold log_backtrace_at config_dir "

massdb_oss_log() {
	echo "[$ROLE] $*"
}

massdb_oss_err() {
	echo "[$ROLE] 错误: $*" >&2
}

massdb_oss_trim() {
	local s=$1
	s=${s#"${s%%[![:space:]]*}"}
	s=${s%"${s##*[![:space:]]}"}
	printf '%s' "$s"
}

# 读 <角色>.conf 到 CONF_KEYS / CONF_VALUES。格式：一行一个 key = value，按第一个 = 拆分，
# 键值两侧空白去掉；# 开头的行和空行跳过；值原样传给 oss，不做引号和变量展开；
# 多值按 oss 的写法用逗号连接；同一个键出现两次报错。
massdb_oss_read_conf() {
	CONF_KEYS=()
	CONF_VALUES=()
	if [ ! -f "$ROLE_CONF" ]; then
		massdb_oss_err "找不到配置文件 $ROLE_CONF"
		return 1
	fi
	local line key value n=0 i
	while IFS= read -r line || [ -n "$line" ]; do
		n=$((n + 1))
		line=$(massdb_oss_trim "${line%$'\r'}")
		case $line in
		'' | '#'*) continue ;;
		*=*) ;;
		*)
			massdb_oss_err "$ROLE_CONF 第 $n 行不是 key = value 格式: $line"
			return 1
			;;
		esac
		key=$(massdb_oss_trim "${line%%=*}")
		value=$(massdb_oss_trim "${line#*=}")
		if ! [[ $key =~ ^[A-Za-z][A-Za-z0-9._-]*$ ]]; then
			massdb_oss_err "$ROLE_CONF 第 $n 行的键无效: $key"
			return 1
		fi
		for ((i = 0; i < ${#CONF_KEYS[@]}; i++)); do
			if [ "${CONF_KEYS[i]}" = "$key" ]; then
				massdb_oss_err "$ROLE_CONF 第 $n 行重复设置了 $key"
				return 1
			fi
		done
		CONF_KEYS+=("$key")
		CONF_VALUES+=("$value")
	done <"$ROLE_CONF"
}

# 输出某个键的值（没设置或值为空时输出空串）
massdb_oss_conf_get() {
	local i
	for ((i = 0; i < ${#CONF_KEYS[@]}; i++)); do
		if [ "${CONF_KEYS[i]}" = "$1" ]; then
			printf '%s' "${CONF_VALUES[i]}"
			return 0
		fi
	done
	return 1
}

# 生成 WEED_ARGS：全局参数 + 子命令 + 子命令参数。值为空的键跳过（用 oss 默认值）。
# 没设 logdir 时用 <角色>/log，没设 config_dir 时用 <角色>/conf。
massdb_oss_build_args() {
	local global=() role=() i key value
	for ((i = 0; i < ${#CONF_KEYS[@]}; i++)); do
		key=${CONF_KEYS[i]}
		value=${CONF_VALUES[i]}
		[ -n "$value" ] || continue
		case $WEED_GLOBAL_KEYS in
		*" $key "*) global+=("-$key=$value") ;;
		*) role+=("-$key=$value") ;;
		esac
	done
	LOG_DIR=$(massdb_oss_conf_get logdir)
	if [ -z "$LOG_DIR" ]; then
		LOG_DIR=$ROLE_HOME/log
		global+=("-logdir=$LOG_DIR")
	fi
	WEED_CONFIG_DIR=$(massdb_oss_conf_get config_dir)
	if [ -z "$WEED_CONFIG_DIR" ]; then
		WEED_CONFIG_DIR=$ROLE_CONF_DIR
		global+=("-config_dir=$WEED_CONFIG_DIR")
	fi
	WEED_ARGS=(${global[@]+"${global[@]}"} "$ROLE" ${role[@]+"${role[@]}"})
}

# 检查 REQUIRED_DIRS 里的键已设置且目录存在（逗号分隔的多个目录逐个检查）。
# 脚本不创建数据目录，避免挂载点没挂上时数据写到系统盘。
massdb_oss_check_dirs() {
	local key value dir dirs
	for key in $REQUIRED_DIRS; do
		value=$(massdb_oss_conf_get "$key")
		if [ -z "$value" ]; then
			massdb_oss_err "$ROLE_CONF 必须设置 ${key}（持久数据目录）"
			return 1
		fi
		case $value in
		,* | *, | *,,*)
			massdb_oss_err "$key 包含空目录项: $value"
			return 1
			;;
		esac
		IFS=, read -r -a dirs <<<"$value"
		for dir in "${dirs[@]}"; do
			if [ ! -d "$dir" ]; then
				massdb_oss_err "$key 指向的目录不存在: ${dir}；脚本不自动创建数据目录，请先创建并确认已挂载"
				return 1
			fi
		done
	done
}

# 进程存在且不是僵尸
massdb_oss_alive() {
	case ${1:-} in
	'' | 0* | *[!0-9]*) return 1 ;;
	esac
	local stat
	stat=$(ps -o stat= -p "$1" 2>/dev/null) || return 1
	case $(massdb_oss_trim "$stat") in
	'' | Z*) return 1 ;;
	esac
}

# 把进程的命令行逐个参数放进 PROC_ARGS。优先读 /proc/<pid>/cmdline（参数边界准确），
# 没有 /proc 时用 ps -ww（不截断长命令行）。
massdb_oss_proc_args() {
	PROC_ARGS=()
	local arg args
	if [ -r "/proc/$1/cmdline" ]; then
		while IFS= read -r -d '' arg; do
			PROC_ARGS+=("$arg")
		done <"/proc/$1/cmdline"
		[ ${#PROC_ARGS[@]} -gt 0 ] && return 0
	fi
	args=$(ps -ww -o args= -p "$1" 2>/dev/null) || return 1
	read -r -a PROC_ARGS <<<"$args"
	[ ${#PROC_ARGS[@]} -gt 0 ]
}

massdb_oss_is_global_flag() {
	local flag_name=$1
	case $flag_name in
	-*)
		flag_name=${flag_name#-}
		flag_name=${flag_name#-}
		flag_name=${flag_name%%=*}
		case $WEED_GLOBAL_KEYS in
		*" $flag_name "*) return 0 ;;
		esac
		;;
	esac
	return 1
}

massdb_oss_is_global_value_flag() {
	local flag_name=$1
	case $flag_name in
	*=*) return 1 ;;
	-*)
		flag_name=${flag_name#-}
		flag_name=${flag_name#-}
		case $WEED_GLOBAL_VALUE_KEYS in
		*" $flag_name "*) return 0 ;;
		esac
		;;
	esac
	return 1
}

massdb_oss_is_strict_global_flag() {
	local flag_name=$1
	case $flag_name in
	-*)
		flag_name=${flag_name#-}
		flag_name=${flag_name#-}
		flag_name=${flag_name%%=*}
		case $WEED_STRICT_GLOBAL_KEYS in
		*" $flag_name "*) return 0 ;;
		esac
		;;
	esac
	return 1
}

massdb_oss_is_known_role() {
	case $1 in
	master | volume | filer | s3) return 0 ;;
	esac
	return 1
}

# 进程是本角色的 oss：可执行文件名为 oss，第一个不以 - 开头的参数是本角色子命令。
# 用于识别 pid 被别的进程复用的残留 pid 文件。无 /proc 时先用 ps -o comm= 校验
# 可执行文件名，再按词法定位真实子命令（兼容安装路径或参数里含空格及其他角色名）。
massdb_oss_is_ours() {
	local word comm args rest i j k next skip_next=0 saw_dd=0 after_global_eq=0 after_path_flag=0 pending_path_flag=0 last_path_val="" has_later_strict has_later_flag has_later_role_flag has_later_role exec_idx=-1 tokens=() raw_tokens=()
	if [ -r "/proc/$1/cmdline" ]; then
		massdb_oss_proc_args "$1" || return 1
		case ${PROC_ARGS[0]} in
		oss | */oss) ;;
		*) return 1 ;;
		esac
		for word in "${PROC_ARGS[@]:1}"; do
			if [ "$skip_next" = 1 ]; then
				skip_next=0
				continue
			fi
			if [ "$saw_dd" = 0 ]; then
				if [ "$word" = "--" ]; then
					saw_dd=1
					continue
				fi
				case $word in
				-*)
					if massdb_oss_is_global_value_flag "$word"; then
						skip_next=1
					fi
					continue
					;;
				esac
			fi
			[ "$word" = "$ROLE" ]
			return
		done
		return 1
	fi
	comm=$(ps -o comm= -p "$1" 2>/dev/null) || return 1
	comm=$(massdb_oss_trim "$comm")
	case $comm in
	oss | */oss) ;;
	*) return 1 ;;
	esac
	args=$(ps -ww -o args= -p "$1" 2>/dev/null) || return 1
	if [ "$args" = "$comm" ]; then
		rest=""
	elif [ "${args#"$comm "}" != "$args" ]; then
		rest=${args#"$comm "}
	elif [ -n "${OSS_BIN:-}" ] && [ "${args#"$OSS_BIN "}" != "$args" ]; then
		rest=${args#"$OSS_BIN "}
	else
		read -r -a raw_tokens <<<"$args"
		for ((k = 0; k < ${#raw_tokens[@]}; k++)); do
			case ${raw_tokens[k]} in
			-*) break ;;
			oss | */oss)
				if [ "$exec_idx" -ge 0 ] && [ "$k" -gt 0 ] && massdb_oss_is_known_role "${raw_tokens[k - 1]}"; then
					break
				fi
				exec_idx=$k
				;;
			esac
		done
		[ "$exec_idx" -ge 0 ] || return 1
		for ((k = exec_idx + 1; k < ${#raw_tokens[@]}; k++)); do
			tokens+=("${raw_tokens[k]}")
		done
	fi
	if [ "$exec_idx" -lt 0 ]; then
		read -r -a tokens <<<"$rest"
	fi
	for ((i = 0; i < ${#tokens[@]}; i++)); do
		word=${tokens[i]}
		if [ "$skip_next" = 1 ]; then
			skip_next=0
			after_global_eq=1
			if [ "$pending_path_flag" = 1 ]; then
				after_path_flag=1
				last_path_val=$word
				pending_path_flag=0
			fi
			continue
		fi
		if [ "$saw_dd" = 0 ]; then
			if [ "$word" = "--" ]; then
				saw_dd=1
				after_global_eq=0
				continue
			fi
			case $word in
			-*)
				if massdb_oss_is_global_value_flag "$word"; then
					skip_next=1
					after_path_flag=0
					last_path_val=""
					case $word in
					-logdir | --logdir | -config_dir | --config_dir) pending_path_flag=1 ;;
					*) pending_path_flag=0 ;;
					esac
					continue
				fi
				if massdb_oss_is_global_flag "$word"; then
					after_global_eq=1
					case $word in
					-logdir=* | --logdir=* | -config_dir=* | --config_dir=*)
						after_path_flag=1
						last_path_val=${word#*=}
						;;
					*)
						after_path_flag=0
						last_path_val=""
						;;
					esac
					continue
				fi
				return 1
				;;
			esac
		fi
		if [ "$saw_dd" = 1 ] || [ "$after_global_eq" = 0 ]; then
			[ "$word" = "$ROLE" ]
			return
		fi
		has_later_strict=0
		has_later_flag=0
		has_later_role_flag=0
		has_later_role=0
		for ((j = i + 1; j < ${#tokens[@]}; j++)); do
			case ${tokens[j]} in
			--)
				has_later_strict=1
				break
				;;
			-*)
				has_later_flag=1
				if massdb_oss_is_strict_global_flag "${tokens[j]}"; then
					has_later_strict=1
					break
				fi
				if massdb_oss_is_global_flag "${tokens[j]}"; then
					for ((k = j + 1; k < ${#tokens[@]}; k++)); do
						if massdb_oss_is_known_role "${tokens[k]}"; then
							has_later_role_flag=1
							break
						fi
					done
				fi
				;;
			*)
				if massdb_oss_is_known_role "${tokens[j]}"; then
					has_later_role=1
				fi
				;;
			esac
		done
		# 若后续仍有全局专用参数（或 --），或全局参数后仍跟着角色子命令，当前词必在全局参数值内部。
		if [ "$has_later_strict" = 1 ] || [ "$has_later_role_flag" = 1 ]; then
			continue
		fi
		next=""
		if [ $((i + 1)) -lt ${#tokens[@]} ]; then
			next=${tokens[i + 1]}
		fi
		if [ -n "$next" ]; then
			case $next in
			-*) ;;
			*)
				# 后续仍有其他 -flag，或当前处于路径类全局参数值且后续出现已知角色子命令，则当前词仍是含空格路径的中间片段。
				if [ "$has_later_flag" = 1 ] || { [ "$after_path_flag" = 1 ] && [ "$has_later_role" = 1 ]; }; then
					last_path_val="$last_path_val $word"
					continue
				fi
				;;
			esac
		elif [ "$after_path_flag" = 1 ]; then
			# 末尾词紧跟 -logdir=... / -config_dir=... 且无任何子命令参数时，
			# 仅当路径前缀独立存在且拼接后不存在时视其为子命令，避免将含空格路径误判为角色名。
			if [ ! -e "$last_path_val" ] || [ -e "$last_path_val $word" ]; then
				return 1
			fi
		fi
		[ "$word" = "$ROLE" ]
		return
	done
	return 1
}

# 输出 pid 文件里记录的进程号（文件不存在或内容不是数字时返回 1）
massdb_oss_pid_from_file() {
	local pid
	[ -f "$PID_FILE" ] || return 1
	IFS= read -r pid <"$PID_FILE" || [ -n "$pid" ] || return 1
	pid=$(massdb_oss_trim "$pid")
	case $pid in
	'' | *[!0-9]*) return 1 ;;
	esac
	printf '%s' "$pid"
}

massdb_oss_write_pid() {
	local tmp="$PID_FILE.tmp.$$"
	if echo "$1" >"$tmp" && mv -f "$tmp" "$PID_FILE"; then
		return 0
	fi
	rm -f "$tmp"
	return 1
}

massdb_oss_rm_pid_if() {
	local cur
	cur=$(massdb_oss_pid_from_file 2>/dev/null) || return 0
	if [ "$cur" = "$1" ]; then
		rm -f "$PID_FILE"
	fi
	return 0
}

MASSDB_OSS_LOCK_HELD=0

massdb_oss_write_dir_pid() {
	local dir=$1 tmp="$1/.pid.$$"
	if echo "$$" >"$tmp" 2>/dev/null && mv -f "$tmp" "$dir/pid" 2>/dev/null; then
		return 0
	fi
	rm -f "$tmp" 2>/dev/null || true
	return 1
}

massdb_oss_parse_grace() {
	local g=${1:-2}
	case $g in
	'' | *[!0-9]*) printf '2' ;;
	*)
		g=$((10#$g))
		[ "$g" -ge 1 ] || g=1
		printf '%s' "$g"
		;;
	esac
}

massdb_oss_read_dir_pid_wait() {
	local dir=$1 grace holder waited=0 max_ticks
	grace=$(massdb_oss_parse_grace "$2")
	max_ticks=$((grace * 10))
	holder=$(cat "$dir/pid" 2>/dev/null || true)
	holder=$(massdb_oss_trim "$holder")
	while [ -z "$holder" ] && [ -d "$dir" ] && [ "$waited" -lt "$max_ticks" ]; do
		sleep 0.1
		waited=$((waited + 1))
		holder=$(cat "$dir/pid" 2>/dev/null || true)
		holder=$(massdb_oss_trim "$holder")
	done
	printf '%s' "$holder"
}

massdb_oss_release_dir_if_ours() {
	local dir=$1 holder
	holder=$(cat "$dir/pid" 2>/dev/null || true)
	holder=$(massdb_oss_trim "$holder")
	if [ "$holder" = "$$" ]; then
		rm -f "$dir/pid" 2>/dev/null || true
		rmdir "$dir" 2>/dev/null || true
	fi
}

massdb_oss_lock() {
	local holder grace gate_file="${LOCK_DIR}.gate" gate_wait
	grace=$(massdb_oss_parse_grace "${LOCK_EMPTY_GRACE_SECONDS:-2}")
	gate_wait=$((grace + 5))

	# 用 OS 内核 flock(2)（Linux flock / macOS lockf）串行化锁检查、陈旧锁清理与 mkdir+写 PID；
	# gate_file 永不 unlink 以保证所有进程锁定同一 inode，且任何持锁者被 SIGKILL 时内核 0ms 释放，
	# 彻底消除 .reclaim/.sweep 状态机的 TOCTOU 双持锁与永久死锁。
	if ! { exec 9>>"$gate_file"; } 2>/dev/null; then
		massdb_oss_err "无法打开锁门控文件 ${gate_file}"
		return 1
	fi
	if command -v flock >/dev/null 2>&1; then
		if ! flock -w "$gate_wait" 9; then
			exec 9>&-
			massdb_oss_err "另一个启停操作正在进行（锁目录 ${LOCK_DIR}）"
			return 1
		fi
	elif command -v lockf >/dev/null 2>&1; then
		if ! lockf -t "$gate_wait" 9; then
			exec 9>&-
			massdb_oss_err "另一个启停操作正在进行（锁目录 ${LOCK_DIR}）"
			return 1
		fi
	fi

	if [ -d "$LOCK_DIR" ]; then
		holder=$(massdb_oss_read_dir_pid_wait "$LOCK_DIR" "$grace")
		if [ -n "$holder" ] && massdb_oss_alive "$holder"; then
			exec 9>&-
			massdb_oss_err "另一个启停操作正在进行（锁目录 ${LOCK_DIR}，pid ${holder}）"
			return 1
		fi
		rm -rf "$LOCK_DIR"
	fi
	if mkdir "$LOCK_DIR" 2>/dev/null; then
		if massdb_oss_write_dir_pid "$LOCK_DIR" && [ "$(massdb_oss_trim "$(cat "$LOCK_DIR/pid" 2>/dev/null || true)")" = "$$" ]; then
			MASSDB_OSS_LOCK_HELD=1
			exec 9>&-
			return 0
		fi
		massdb_oss_release_dir_if_ours "$LOCK_DIR"
	fi
	exec 9>&-
	massdb_oss_err "另一个启停操作正在进行（锁目录 ${LOCK_DIR}）"
	return 1
}

massdb_oss_unlock() {
	[ "${MASSDB_OSS_LOCK_HELD:-0}" = 1 ] || return 0
	MASSDB_OSS_LOCK_HELD=0
	massdb_oss_release_dir_if_ours "$LOCK_DIR"
}

massdb_oss_start() {
	local daemon=0 arg pid out
	for arg in "$@"; do
		case $arg in
		--daemon) daemon=1 ;;
		-h | --help)
			echo "用法: start_$ROLE.sh [--daemon]"
			echo "  按 $ROLE_CONF 启动 oss ${ROLE}；--daemon 时后台运行，输出写 <logdir>/$ROLE.out"
			return 0
			;;
		*)
			massdb_oss_err "未知参数: $arg"
			return 2
			;;
		esac
	done
	if [ ! -x "$OSS_BIN" ]; then
		massdb_oss_err "找不到可执行的 $OSS_BIN"
		return 1
	fi
	cd "$ROLE_HOME" || return 1
	massdb_oss_read_conf || return 1

	massdb_oss_lock || return 1
	trap 'massdb_oss_unlock' EXIT

	if pid=$(massdb_oss_pid_from_file); then
		if massdb_oss_alive "$pid" && massdb_oss_is_ours "$pid"; then
			massdb_oss_err "已在运行（pid ${pid}），拒绝重复启动"
			massdb_oss_unlock
			return 1
		fi
		massdb_oss_log "清理残留的 pid 文件（pid $pid 已不在运行或不是本角色进程）"
		massdb_oss_rm_pid_if "$pid"
	elif [ -e "$PID_FILE" ]; then
		massdb_oss_log "清理内容无效的 pid 文件"
		rm -f "$PID_FILE"
	fi

	massdb_oss_build_args
	massdb_oss_check_dirs || { massdb_oss_unlock; return 1; }
	if ! mkdir -p "$LOG_DIR"; then
		massdb_oss_err "无法创建日志目录 $LOG_DIR"
		massdb_oss_unlock
		return 1
	fi
	export WEED_CONFIG_DIR

	if [ "$daemon" = 0 ]; then
		massdb_oss_write_pid $$ || { massdb_oss_unlock; return 1; }
		massdb_oss_unlock
		trap - EXIT
		exec "$OSS_BIN" "${WEED_ARGS[@]}"
	fi

	out=$LOG_DIR/$ROLE.out
	echo "==== $(date '+%Y-%m-%d %H:%M:%S') start: $OSS_BIN ${WEED_ARGS[*]}" >>"$out" || { massdb_oss_unlock; return 1; }
	if command -v setsid >/dev/null 2>&1; then
		setsid nohup "$OSS_BIN" "${WEED_ARGS[@]}" >>"$out" 2>&1 </dev/null &
	else
		nohup "$OSS_BIN" "${WEED_ARGS[@]}" >>"$out" 2>&1 </dev/null &
	fi
	pid=$!
	if ! massdb_oss_write_pid "$pid"; then
		kill -TERM "$pid" 2>/dev/null || true
		massdb_oss_unlock
		return 1
	fi
	sleep "${START_CHECK_SECONDS:-3}"
	if ! massdb_oss_alive "$pid"; then
		massdb_oss_rm_pid_if "$pid"
		massdb_oss_err "启动后立即退出，$out 末尾："
		tail -n 20 "$out" >&2
		massdb_oss_unlock
		return 1
	fi
	massdb_oss_unlock
	trap - EXIT
	massdb_oss_log "已启动（pid ${pid}），输出写入 $out"
}

# 发 SIGTERM 并等待退出；超时返回非 0，不发 SIGKILL（由调用方决定）。
massdb_oss_stop() {
	local timeout=${STOP_TIMEOUT:-30} pid waited=0
	while [ $# -gt 0 ]; do
		case $1 in
		--timeout)
			[ $# -ge 2 ] || {
				massdb_oss_err "--timeout 需要秒数"
				return 2
			}
			timeout=$2
			shift 2
			;;
		-h | --help)
			echo "用法: stop_$ROLE.sh [--timeout 秒]"
			echo "  向 $PID_FILE 记录的进程发 SIGTERM，等待退出（默认 ${STOP_TIMEOUT:-30} 秒），超时返回 1"
			return 0
			;;
		*)
			massdb_oss_err "未知参数: $1"
			return 2
			;;
		esac
	done
	case $timeout in
	'' | *[!0-9]*)
		massdb_oss_err "等待秒数无效: $timeout"
		return 2
		;;
	esac

	massdb_oss_lock || return 1
	trap 'massdb_oss_unlock' EXIT

	if ! pid=$(massdb_oss_pid_from_file); then
		[ -e "$PID_FILE" ] && rm -f "$PID_FILE"
		massdb_oss_unlock
		trap - EXIT
		massdb_oss_log "未在运行"
		return 0
	fi
	if ! massdb_oss_alive "$pid"; then
		massdb_oss_rm_pid_if "$pid"
		massdb_oss_unlock
		trap - EXIT
		massdb_oss_log "未在运行（清理残留的 pid 文件，pid ${pid}）"
		return 0
	fi
	if ! massdb_oss_is_ours "$pid"; then
		massdb_oss_rm_pid_if "$pid"
		massdb_oss_unlock
		trap - EXIT
		massdb_oss_log "pid $pid 不是本角色的 oss 进程，按残留 pid 文件清理，未发送信号"
		return 0
	fi
	if ! kill -TERM "$pid" 2>/dev/null; then
		if ! massdb_oss_alive "$pid"; then
			massdb_oss_rm_pid_if "$pid"
			massdb_oss_unlock
			trap - EXIT
			massdb_oss_log "已停止（等待 0 秒）"
			return 0
		fi
		massdb_oss_unlock
		trap - EXIT
		massdb_oss_err "向 pid $pid 发送 SIGTERM 失败"
		return 1
	fi
	massdb_oss_log "已向 pid $pid 发送 SIGTERM，最多等待 $timeout 秒"
	while massdb_oss_alive "$pid" && massdb_oss_is_ours "$pid"; do
		if [ "$waited" -ge "$timeout" ]; then
			massdb_oss_unlock
			trap - EXIT
			massdb_oss_err "等待 $timeout 秒后 pid $pid 仍在运行（未发送 SIGKILL）"
			return 1
		fi
		sleep 1
		waited=$((waited + 1))
	done
	massdb_oss_rm_pid_if "$pid"
	massdb_oss_unlock
	trap - EXIT
	massdb_oss_log "已停止（等待 ${waited} 秒）"
}
