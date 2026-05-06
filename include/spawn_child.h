/*
 * Copyright (C) 2015 Mail.RU
 * Copyright (C) 2015 Yuriy Vostrikov
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions
 * are met:
 * 1. Redistributions of source code must retain the above copyright
 *    notice, this list of conditions and the following disclaimer.
 * 2. Redistributions in binary form must reproduce the above copyright
 *    notice, this list of conditions and the following disclaimer in the
 *    documentation and/or other materials provided with the distribution.
 *
 * THIS SOFTWARE IS PROVIDED BY AUTHOR AND CONTRIBUTORS ``AS IS'' AND
 * ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED.  IN NO EVENT SHALL AUTHOR OR CONTRIBUTORS BE LIABLE
 * FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
 * DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS
 * OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION)
 * HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT
 * LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY
 * OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF
 * SUCH DAMAGE.
 */
#ifndef __SPAWN_CHILD_H
#define __SPAWN_CHILD_H

/**
 * @brief Запущенный процесс
 */
struct child
{
	/**
	 * @brief Идентификатор процесса
	 */
	pid_t pid;

	/**
	 * @brief Дескриптор файла, через который можно взаимодействовать с
	 *        запущенным процессом
	 *
	 * Если взаимодействие не нужно, то тот, кто вызвал функцию spawn_child
	 * отвечает за то, чтобы его закрыть.
	 */
	int fd;
};

/**
 * @brief Передать через заданный сокет дескриптор файла и дополнительные данные
 *
 * @param[in] _sock сокет, через который отправляются данные
 * @param[in] _fd файловый дескриптор для передачи (если не нужно передавать, то
 *                может быть -1)
 * @param[in] _iov вектор данных для передачи
 * @param[in] _iovlen количество элементов в векторе данных
 *
 * @return количество переданных данных
 */
ssize_t sendfd (int _sock, int _fd, struct iovec* _iov, int _iovlen);

/**
 * @brief Получить из заданного сокета дескриптор файла и дополнительные данные
 *
 * @param[in] _sock сокет, через который принимаются данные
 * @param[out] _fd указатель на дескриптор файла, в который будет записан полученный
 *                 из сокета дескриптор
 * @param[out] _iov вектор данных, полученный из сокета
 * @param[in] _iovlen количество элементов в векторе данных
 *
 * @return количество принятых данных
 *
 * Данная функция блокирует выполнение программы, поэтому вызывать её в
 * составе нити нельзя!
 */
ssize_t recvfd (int _sock, int* _fd, struct iovec* _iov, int _iovlen);

/**
 * @brief Запросить процесс-шаблон породить новый процесс и запустить в нём
 *        заданный обработчик с передачей ему заданного файлового дескриптора
 *        и дополнительных данных
 *
 * Данная функция форкает не тот процесс, который сейчас запущен, а специальный
 * процесс-шаблон, который запускается в cамом начале работы программы, в котором
 * ещё нет никаких данных и закрыты все сокеты кроме некоторого ограниченного
 * набора (набор зависит от флагов сборки программы). То форкается есть процесс,
 * который по сути содержит только код программы, который разделяется между всеми
 * форкнутыми процессами). После форка данному процессу будет передан файловый
 * дескриптор (@a _fd) для обработки. Такое решение позволяет снизить оверхед по
 * памяти, так как если форкать каждый раз текущий процесс со всеми накопленными
 * данными, то при активной обработке запросов, модифицирующих данные, система
 * начнёт интенсивный процесс дублирования страниц памяти, чего нам абсолютно не
 * нужно.
 *
 * @note эту задачу можно было бы решить просто порождая параллельные потоки,
 *       это было бы быстрее и проще, однако требовало бы контроля, что в этих
 *       потоках нет доступа к разделяемым данным.
 */
struct child spawn_child (const char* _name, int (*_h) (int, int, void*, int), int _fd, const void* _data, int _len);

/**
 * @brief Запуск процесса шаблона для порождения дочерних процессов
 *
 * Делаем через функцию а не через инициализацию модуля, как раньше, так как
 * в данной функции в процессе шаблоне управление будет зациклено на ожидании
 * запросов на порождение дочерних процессов и инициализация модуля повиснет
 * в незавершённом состоянии.
 *
 * Данная функция должна вызываться строго из основного потока программы,
 * чтобы нить, в которой будут выполняться функции, запускаемые в дочерних
 * процессах получали стек, аналогичный стеку главной программы, а не стеку
 * fiber.
 */
void spawner_init ();

#endif /* __SPAWN_CHILD_H */
