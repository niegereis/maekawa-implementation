package br.ufop.bcc362.maekawa.store;

import java.util.List;
import java.util.stream.IntStream;

/**
 * Parametros de um membro do Store. Nesta etapa (sem eleicao ainda) o primario e fixo:
 * sempre o pid 0. A promocao por epoca entra numa proxima etapa do TP3.
 *
 * @param pid       id do membro (0..n-1)
 * @param n         total de membros (3, para A1)
 * @param epoch     epoca atual (fixa em 0 ate a eleicao existir)
 * @param persistence persistencia local chamada antes de cada ACK
 */
public record StoreNodeConfig(int pid, int n, long epoch, Persistence persistence) {
    public static StoreNodeConfig defaults(int pid, int n) {
        return new StoreNodeConfig(pid, n, 0, Persistence.NONE);
    }

    public StoreNodeConfig withPersistence(Persistence p) {
        return new StoreNodeConfig(pid, n, epoch, p);
    }

    public static String nodeName(int pid) {
        return "store-" + pid;
    }

    public static int pidOf(String name) {
        return Integer.parseInt(name.substring(name.lastIndexOf('-') + 1));
    }

    public String selfName() {
        return nodeName(pid);
    }

    public List<String> memberNames() {
        return IntStream.range(0, n).mapToObj(StoreNodeConfig::nodeName).toList();
    }

    /** Fixo nesta etapa: pid 0. Fica substituivel quando a promocao por epoca existir. */
    public int primaryPid() {
        return 0;
    }

    public String primaryName() {
        return nodeName(primaryPid());
    }

    public boolean isPrimary() {
        return pid == primaryPid();
    }

    /** Maioria, incluindo o proprio nó: 2 de 3 para N=3. */
    public int quorum() {
        return n / 2 + 1;
    }
}
