#!/usr/bin/perl -s

use strict;
use warnings;
use IO::Socket::INET;
use vars qw/$s/;

my $version = 0.999;

$| = 1; # autoflush
my $iproto_sync = 1;
my $iproto_len = 0;

sub usage
{
	my $msg = shift;
	my $name = $0 =~ /([^\/]+)$/ ? $1 : $0;

	print "$msg\n\n" if $msg;
	print <<EOD;
Shard create/alter:
	$name -s=<HOST> shard <SID> create raft <MODULE> [PEER1] [PEER2] [PEER3] [PEER4]
	$name -s=<HOST> shard <SID> leader <PEER>
	$name -s=<HOST> shard <SID> delete
	$name -s=<HOST> shard <SID> mode <por|raft>
	$name -s=<HOST> shard <SID> add_peer <PEER>
	$name -s=<HOST> shard <SID> remove_peer <PEER>
	$name -s=<HOST> shard <SID> leader_force
	$name -s=<HOST> shard <SID> reset

Object space create/drop/truncate:
	$name -s=<HOST> shard <SID> space <OID> create [no_snap] [no_wal] <INDEX CONF>
	$name -s=<HOST> shard <SID> space <OID> drop
	$name -s=<HOST> shard <SID> space <OID> truncate

Index create/drop:
	$name -s=<HOST> shard <SID> space <OID> index <IID> create <INDEX CONF>
	$name -s=<HOST> shard <SID> space <OID> index <IID> drop

where:
	HOST: addr:port
	SID: 0-65535
	OID: 0-255
	IID: 0-9
	MODULE: module name
	LEADER, PEER{N}: peer.name from octopus.cfg
	INDEX CONF: <INDEX TYPE> [unique] <FIELD0 CONF> [FIELD1 CONF] ... [FIELD7 CONF]
	INDEX TYPE: hash|numhash|tree|sptree|fasttree|compacttree
	FIELD CONF: <FIELD TYPE> <FID> [desc|asc]
	FID: 0-255
	FIELD TYPE: unum16|snum16|unum32|snum32|unum64|snum64|string
EOD

	exit 1;
}

#
# Вернуть значение ассоциативного массива, если в параметре командной
# строки содержится его ключ и сдвинуть параметры командной строки
#
sub shift_opt
{
	#
	# Преобразуем ассоциативный массив параметров в хэш
	#
	my %h = @_;

	#
	# Для каждого элемента хэша
	#
	foreach (keys %h)
	{
		#
		# Если параметр командной строки определён и соответствует ключу, то
		# возвращаем связанное с ним значение со сдвигом командной строки
		#
		if ((defined $ARGV[0]) and ($_ eq $ARGV[0]))
		{
			shift @ARGV;
			return $h{$_};
		}
	}

	#
	# Если ничего не нашли, то возвращаем неопределённое значение
	#
	return undef;
}

#
# Преобразование параметра командной строки в код субкоманды со
# сдвигом параметров командной строки
#
sub shift_cast
{
	#
	# Преобразуем входной массив аргументов в хэш (понадобится для
	# вывода ошибки)
	#
	my %h = @_;

	#
	# Получаем значение массива параметров, соответствующее параметру командной
	# строки
	#
	my $r = shift_opt (@_);

	#
	# Если значение не определено, то выводим сообщение об ошибке и подсказку,
	# а затем - завершаем программу
	#
	if (not defined $r)
	{
		$ARGV[0] = 'nothing' if not defined $ARGV[0];
		usage "expect " . join('|', sort keys %h) . " got $ARGV[0]";
	}

	#
	# Возвращаем найденное значение
	#
	return $r;
}

#
# Проверить параметр командной строки по заданной границе и если
# всё норм, то возвратить её значение и сдвинуть параметры командной
# строки
#
sub shift_int
{
	#
	# Тип и максимальное значение параметра
	#
	my ($what, $max) = @_;

	#
	# Проверяем значение параметра
	#
	my $value = $ARGV[0];
	if ((not defined $value) or ($value !~ /^\d+$/) or ($value < 0) or ($value > $max))
	{
		$value = 'nothing' if not defined $value;
		usage "expect $what: 0-$max, got $value";
	}

	return shift @ARGV;
}

#
# Преобразование кода субкоманды в код сообщения
#
sub cast_subcode
{
	#
	# Единственный параметр - код субкоманды
	#
	my ($subcode) = @_;

	#
	# Для субкоманды create
	#
	if ($subcode == 0)
	{
		return 0xff05;
	}

	#
	# Для субкоманд delete, add_peer, remove_peer, leader и mode
	#
	if (($subcode == 1) || ($subcode == 3) || ($subcode == 4) || ($subcode == 5) || ($subcode == 6))
	{
		return 0xff02;
	}

	#
	# Для субкоманд leader_force и reset
	#
	return 0xff07;
}

sub msg_shard
{
	#
	# Единственный параметр - идентификатор шарда в виде целого числа
	#
	my ($sid) = @_;

	#
	# Версия запроса всегда равна 2
	#
	my $version = 2;

	#
	# Преобразуем следующий параметр командной строки в код субкоманды
	#
	my $msg_subcode = shift_cast ('create' => 0,
								  'delete' => 1,
								  'add_peer' => 3,
								  'remove_peer' => 4,
								  'leader' => 5,
								  'mode' => 6,
								  'leader_force' => 7,
								  'reset' => 8);

	#
	# По коду субкоманды находим код сообщения
	#
	my $msg_code = cast_subcode ($msg_subcode);

	#
	# Пакуем общие параметры сообщения
	#
	my $msg = pack ("SSLLCC", $msg_code, $sid, 0, 1, $version, $msg_subcode);

	#
	# Для команды создания шарда
	#
	if ($msg_subcode == 0)
	{
		#
		# Следующий параметр командной строки - тип шарда (сейчас только один - RAFT)
		#
		my $type = shift_cast (raft => 0);

		#
		# Следующий параметр командной строки - имя модуля
		#
		my $module = shift @ARGV;

		#
		# Оставшиеся параметры - список фолловеров
		#
		my @peers = @ARGV;

		#
		# Добавляем к сообщению тип шарда
		#
		$msg .= pack ("C", $type);

		#
		# Добавляем к сообщению имя модуля
		#
		my $module_len = length ($module) + 1;
		$msg .= pack ("Ca".$module_len, $module_len, $module);

		#
		# Добавляем к сообщению общее число фолловеров
		#
		$msg .= pack ("C", scalar (@peers));

		#
		# Добавляем к сообщению сами фолловеры
		#
		foreach my $peer (@peers)
		{
			my $peer_len = length ($peer) + 1;
			$msg .= pack ("Ca".$peer_len, $peer_len, $peer);
		}
	}
	elsif (($msg_subcode == 3) || ($msg_subcode == 4) || ($msg_subcode == 5))
	{
		#
		# Пакуем имя фолловера
		#
		my $peer = shift @ARGV;
		if (defined $peer)
		{
			my $peer_len = length ($peer) + 1;
			$msg .= pack ("Ca".$peer_len, $peer_len, $peer);
		}
	}
	elsif ($msg_subcode == 6)
	{
		#
		# Пакуем режим синхронизации
		#
		my $mode = shift_cast (por => 0, raft => 1);
		$msg .= pack ("C", $mode);
	}

	return $msg;
}

sub index_conf {
    my $version = 0x10;
    my $type = shift_cast(hash => 0, tree => 5,
			  numhash => 1, sptree => 3,
			  fasttree => 3, compacttree => 4,
			  postree => 5);
    my $unique = shift_opt(unique => 1) || 0;

    if ($type == 1 || $type == 2) {
	$unique = 1;
    }

    my @fields;
    do {
	my $ftype = shift_cast(unum16 => 1, snum16 => 2,
			       unum32 => 3, snum32 => 4,
			       unum64 => 5, snum64 => 6,
			       unum8  => 8, snum8  => 9,
			       string => 7);
	my $fid = shift_int('FID', 255);
	my $order = shift_opt(asc => 1, desc => 0xff) || 1;
	push @fields, $fid, $order, $ftype;
    } while (scalar @ARGV > 0);
    my $cardinality =  @fields / 3;
    usage "too many index fields" if $cardinality > 8;

    pack ('C*',
	  $version, $cardinality, $type, $unique,
	  @fields);
}

sub msg_obj_space {
    my ($sid, $oid) = @_;
    my $msg_code = shift_cast(create => 240, drop => 242, truncate => 244);
    my $flags = 0;

    my $req;
    if ($msg_code == 240) {
        $flags |= (shift_opt(no_snap => 1) ? 0 : 1);
	$flags |= (shift_opt(no_wal  => 2) ? 0 : 2);
	my $cardinality = 0;
	$req = pack("LLC", $oid, $flags, $cardinality) . index_conf();
    } else {
	$req = pack("LL", $oid, $flags);
    }

    return pack("SSLL", $msg_code, $sid, $iproto_len, $iproto_sync) . $req;
}

sub msg_index {
    my ($sid, $oid, $iid) = @_;
    my $msg_code = shift_cast(create => 241, drop => 243);
    my $flags = 0;
    my $index_conf = $msg_code == 241 ? index_conf() : "";
    return pack("SSLL" . "LLC",
		$msg_code, $sid, $iproto_len, $iproto_sync,
		$oid, $flags, $iid) . $index_conf;
}

#
# Проверить наличие и аргумента командной строки заданному
# регулярному выражению
#
sub op
{
	if ((not defined $ARGV[0]) or ($ARGV[0] !~ /^$_[0]$/))
	{
		$ARGV[0] = 'nothing' if not defined $ARGV[0];
		usage "expect $_[0], got $ARGV[0]\n";
	}

	return $ARGV[0];
}

usage() unless $s;

my ($sid, $oid, $iid, $req, $resp);

op ('shard');
shift @ARGV;

#
# Идентификатор шарда
#
$sid = shift_int ('SID', 65535);

#
# Если операция не равна obj_space
#
if (op (qr/create|delete|add_peer|remove_peer|leader|mode|leader_force|reset|space/) ne 'space')
{
	$req = msg_shard ($sid);
}
else
{
	shift @ARGV;
	$oid = shift_int ('OID', 255);
	if (op (qr/create|drop|truncate|index/) ne 'index')
	{
		$req = msg_obj_space($sid, $oid);
	}
	else
	{
		shift @ARGV;
		$iid = shift_int ('IID', 9);
		$req = msg_index ($sid, $oid, $iid);
	}
}

#
# Корректируем длину сообщения по реальной длине минус заголовок @a iproto
#
substr ($req, 4, 4) = pack ('L', length ($req) - 12);

#
# Отправляем сообщение
#
my $sock = new IO::Socket::INET (PeerHost => $s, Proto => 'tcp') or die "connect: $!";
$sock->send ($req);

#
# Ждём и получаем ответ
#
my $ret = $sock->recv ($resp, 1024);
die "recv: $!" if not defined $ret;
die "recv: unexpected EOF" if length $resp < 16;

#
# Распаковываем ответ
#
my ($msg, $len, $sync, $ret_code) = unpack ("LLLL", $resp);
if ($ret_code != 0)
{
	printf ('error: 0x%x %s'."\n", $ret_code, substr ($resp, 16));
}
else
{
	print "ok\n";
}
