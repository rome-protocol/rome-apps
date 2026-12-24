# shellcheck shell=bash
# Reads KEY=value lines from an env file without evaluating them, so that a URL with
# "&" or "?" stays one value. A variable already set in the environment wins, as in Compose.

load_env() {
  local file=$1 line key value
  if [ ! -f "$file" ]; then
    echo "missing $file (copy .env.example to .env and fill it in)" >&2
    return 1
  fi
  while IFS= read -r line || [ -n "$line" ]; do
    line=${line%$'\r'}
    case $line in
      '' | '#'*) continue ;;
    esac
    key=${line%%=*}
    value=${line#*=}
    [[ $key =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]] || continue
    if [ -z "${!key+set}" ]; then
      export "$key=$value"
    fi
  done <"$file"
}
